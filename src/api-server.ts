import express, { Request, Response, NextFunction } from 'express';
import path from 'path';
import { Queue, Job, QueueEvents } from 'bullmq';
import { Server } from 'http';
import rateLimit from 'express-rate-limit';
import swaggerUi from 'swagger-ui-express';
import YAML from 'yamljs';
import { redisConnection } from './redis-connection';
import { IdempotencyManager } from './idempotency';
import { isPoisonPill, getErrorMessage } from './errors';
import { inspectAndReplayFailedJobs } from './replay-service';
import { createMultiRoleBullBoards, enforceReadOnlyMethods } from './monitoring-board';
import { requireUserAuth, requireAdminAuth } from './monitoring-auth';
import { renderQrewLandingPage } from './views/landingPage';
import {
    JobPriority,
    NotificationPayload,
    EmailPayload,
    ImageProcessingPayload,
    ClickSyncPayload,
} from './JobTypes';

export const app = express();

// Strict payload cap (10kb) to prevent RAM exhaustion on public demo ingress
app.use(express.json({ limit: '10kb' }));

// Ingress Rate Limiter: Max 60 requests per minute per IP to protect free-tier Redis
export const ingressLimiter = rateLimit({
    windowMs: 60 * 1000,
    max: 60,
    standardHeaders: true,
    legacyHeaders: false,
    message: {
        error: 'Too Many Requests',
        message: 'Rate limit exceeded. Public demo ingress is limited to 60 requests/min per IP.',
    },
});

// Main default queue instance
export const queue = new Queue('my-queue', { connection: redisConnection });
const idempotency = new IdempotencyManager(redisConnection);

// Single shared QueueEvents instance (1 connection for the entire server to respect connection limits)
export const queueEvents = new QueueEvents('my-queue', {
    connection: redisConnection.duplicate(),
});

// Real-time SSE fan-out registry capped at 50 to protect free-tier instances
const MAX_SSE_CLIENTS = 50;
const sseClients = new Set<Response>();

export function broadcastSSE(event: string, data: unknown) {
    const payload = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
    for (const client of sseClients) {
        try {
            client.write(payload);
        } catch {
            sseClients.delete(client);
        }
    }
}

// 15s keep-alive heartbeat ping so proxies (Render, Cloudflare, Nginx) do not drop idle connections
const pingInterval = setInterval(() => {
    for (const client of sseClients) {
        try {
            client.write(': ping\n\n');
        } catch {
            sseClients.delete(client);
        }
    }
}, 15000);
pingInterval.unref();

// Debounced metrics broadcaster across all connected SSE clients
let metricsBroadcastTimer: NodeJS.Timeout | null = null;
export async function broadcastMetricsSnapshot() {
    if (metricsBroadcastTimer) return;
    metricsBroadcastTimer = setTimeout(async () => {
        metricsBroadcastTimer = null;
        try {
            const counts = await queue.getJobCounts('waiting', 'active', 'completed', 'failed', 'delayed', 'prioritized');
            const totalWaiting = (counts.waiting || 0) + (counts.prioritized || 0);
            broadcastSSE('metrics', {
                active: counts.active || 0,
                waiting: totalWaiting,
                delayed: counts.delayed || 0,
                failed: counts.failed || 0,
                completed: counts.completed || 0,
                paused: counts.paused || 0,
            });
        } catch (err: unknown) {
            console.warn('[SSE Metrics] Failed to broadcast metrics snapshot:', getErrorMessage(err));
        }
    }, 100);
}

// Attach shared QueueEvents listeners
queueEvents.on('waiting', ({ jobId }) => {
    broadcastSSE('waiting', { jobId });
    broadcastMetricsSnapshot();
});

queueEvents.on('active', ({ jobId, prev }) => {
    broadcastSSE('active', { jobId, prev });
    broadcastMetricsSnapshot();
});

queueEvents.on('progress', ({ jobId, data }) => {
    broadcastSSE('progress', { jobId, progress: Number(data) });
});

queueEvents.on('completed', ({ jobId, returnvalue }) => {
    broadcastSSE('completed', { jobId, returnvalue });
    broadcastMetricsSnapshot();
});

queueEvents.on('failed', ({ jobId, failedReason }) => {
    broadcastSSE('failed', { jobId, failedReason });
    broadcastMetricsSnapshot();
});

queueEvents.on('delayed', ({ jobId, delay }) => {
    broadcastSSE('delayed', { jobId, delay });
    broadcastMetricsSnapshot();
});

// Setup multi-role Bull Board instances (Admin vs User Read-Only)
export const { adminRouter, userRouter } = createMultiRoleBullBoards({
    queues: [queue],
});

// Mount User Read-Only Dashboard (Strict user auth + read-only HTTP method guard)
app.use('/user/queues', requireUserAuth, enforceReadOnlyMethods, userRouter);

// Mount Admin Interactive Dashboard (Strict admin auth + full mutation controls)
app.use('/admin/queues', requireAdminAuth, adminRouter);

// Gate Swagger UI off in production unless explicitly enabled via ENABLE_DOCS=true
if (process.env.NODE_ENV !== 'production' || process.env.ENABLE_DOCS === 'true') {
    const openApiDocument = YAML.load(path.resolve(__dirname, '../openapi.yaml')) as swaggerUi.JsonObject;
    app.use('/docs', swaggerUi.serve, swaggerUi.setup(openApiDocument));
}

/**
 * Root Portfolio Landing Page & Interactive Dispatcher Console
 */
app.get('/', (_req: Request, res: Response) => {
    res.setHeader('Content-Type', 'text/html; charset=utf-8');
    res.send(renderQrewLandingPage());
});

/**
 * Health check endpoint: verifies Redis connection readiness
 */
app.get('/health', async (_req: Request, res: Response) => {
    try {
        const ping = await redisConnection.ping();
        return res.json({
            status: 'ok',
            broker: ping === 'PONG' ? 'healthy' : 'degraded',
            queue: queue.name,
            timestamp: new Date().toISOString(),
        });
    } catch (err: unknown) {
        return res.status(503).json({
            status: 'unhealthy',
            error: getErrorMessage(err) || 'Cannot communicate with queue broker',
        });
    }
});

/**
 * Allowed job types in demo environment
 */
export const ALLOWED_JOB_TYPES = ['notification', 'email', 'image-processing', 'click-sync'];

/**
 * Helper to validate job input payloads according to their type
 */
function validateJobPayload(type: string, data: unknown): { valid: boolean; error?: string } {
    if (!ALLOWED_JOB_TYPES.includes(type)) {
        return {
            valid: false,
            error: `Invalid job type "${type}". Allowed demo types are: ${ALLOWED_JOB_TYPES.join(', ')}.`,
        };
    }

    if (!data || typeof data !== 'object') {
        return { valid: false, error: 'Request body must contain a valid "data" object.' };
    }

    switch (type) {
        case 'notification': {
            const p = data as NotificationPayload;
            if (!p.userId || !p.message || !['sms', 'push'].includes(p.channel)) {
                return { valid: false, error: 'Invalid notification data: userId, message, and channel ("sms" | "push") are required.' };
            }
            break;
        }
        case 'email': {
            const p = data as EmailPayload;
            if (!p.to || !p.subject || !p.body) {
                return { valid: false, error: 'Invalid email data: "to", "subject", and "body" are required.' };
            }
            break;
        }
        case 'image-processing': {
            const p = data as ImageProcessingPayload;
            if (!p.imageUrl || !p.dimensions?.width || !p.dimensions?.height || !['jpg', 'png', 'webp'].includes(p.format)) {
                return { valid: false, error: 'Invalid image-processing data: "imageUrl", "dimensions" (width, height), and format ("jpg" | "png" | "webp") are required.' };
            }
            break;
        }
        case 'click-sync': {
            const p = data as ClickSyncPayload;
            if (p.batchSize !== undefined && (typeof p.batchSize !== 'number' || p.batchSize <= 0)) {
                return { valid: false, error: 'Invalid click-sync data: batchSize must be a positive integer.' };
            }
            break;
        }
        default:
            return { valid: false, error: `Unsupported job type "${type}".` };
    }

    return { valid: true };
}

// ==========================================
// 1. SUBMIT JOB ENDPOINT
// ==========================================
async function handleSubmitJob(req: Request, res: Response) {
    const idempotencyKey = req.header('Idempotency-Key');
    const { type, data, priority, options = {} } = req.body;

    if (!type || typeof type !== 'string') {
        return res.status(400).json({
            error: 'Bad Request',
            message: 'A valid "type" field (e.g., "notification", "email", "image-processing") is required.',
        });
    }

    // Payload validation
    const validation = validateJobPayload(type, data);
    if (!validation.valid) {
        return res.status(400).json({
            error: 'Bad Request',
            message: validation.error,
        });
    }

    // Handle Idempotency if key is supplied
    let bodyHash = '';
    if (idempotencyKey) {
        bodyHash = idempotency.computeHash(req.body);
        const check = await idempotency.checkOrLock(idempotencyKey, bodyHash);

        if (check.state === 'PAYLOAD_MISMATCH') {
            return res.status(422).json({
                error: 'Unprocessable Entity',
                message: 'Idempotency-Key already used with a different request payload.',
            });
        }
        if (check.state === 'IN_FLIGHT') {
            return res.status(409).json({
                error: 'Conflict',
                message: 'A request with this Idempotency-Key is currently in flight. Please retry shortly.',
            });
        }
        if (check.state === 'CACHED') {
            return res.status(check.response.statusCode).json(check.response.body);
        }
    }

    try {
        // Enqueue Job into BullMQ
        const job = await queue.add(type, data, {
            priority: priority ?? JobPriority.MEDIUM,
            attempts: options.attempts ?? 3,
            delay: options.delayMs ?? 0,
            backoff: options.backoff ?? {
                type: 'exponential',
                delay: 1000,
            },
            removeOnComplete: 1000,
            removeOnFail: { count: 1000 },
        });

        const responsePayload = {
            jobId: job.id,
            queue: queue.name,
            type: job.name,
            status: 'waiting',
            enqueuedAt: new Date(job.timestamp).toISOString(),
            _links: {
                self: `/api/v1/queues/${queue.name}/jobs/${job.id}`,
                status: `/api/v1/queues/${queue.name}/jobs/${job.id}/status`,
            },
        };

        if (idempotencyKey) {
            await idempotency.saveResponse(idempotencyKey, bodyHash, {
                statusCode: 202,
                body: responsePayload,
            });
        }

        res.setHeader('Location', `/api/v1/queues/${queue.name}/jobs/${job.id}`);
        return res.status(202).json(responsePayload);
    } catch (error: unknown) {
        if (idempotencyKey) {
            await idempotency.release(idempotencyKey);
        }
        return res.status(503).json({
            error: 'Service Unavailable',
            message: 'Failed to enqueue job onto broker.',
            details: getErrorMessage(error),
        });
    }
}

app.post('/api/v1/jobs', ingressLimiter, handleSubmitJob);
app.post('/api/v1/queues/:queueName/jobs', ingressLimiter, handleSubmitJob);

// 2. CHECK STATUS / PROGRESS ENDPOINTS

async function handleGetJob(req: Request, res: Response) {
    try {
        const rawId = req.params.id;
        const jobId = Array.isArray(rawId) ? rawId[0] : rawId;

        if (!jobId) {
            return res.status(400).json({
                error: 'Bad Request',
                message: 'Job ID parameter is required.',
            });
        }

        const job = await queue.getJob(jobId);
        if (!job) {
            return res.status(404).json({
                error: 'Not Found',
                message: `Job ${jobId} does not exist or has expired.`,
            });
        }

        const state = await job.getState();

        return res.json({
            jobId: job.id,
            name: job.name,
            queue: queue.name,
            type: job.name,
            state,
            progress: job.progress ?? 0,
            attemptsMade: job.attemptsMade,
            data: job.data,
            returnValue: job.returnvalue ?? null,
            failedReason: job.failedReason ?? null,
            stackTrace: job.stacktrace ?? [],
            timestamps: {
                enqueuedAt: new Date(job.timestamp).toISOString(),
                processedOn: job.processedOn ? new Date(job.processedOn).toISOString() : null,
                finishedOn: job.finishedOn ? new Date(job.finishedOn).toISOString() : null,
            },
        });
    } catch (error: unknown) {
        return res.status(500).json({ error: 'Internal Server Error', details: getErrorMessage(error) });
    }
}

app.get('/api/v1/jobs/:id', handleGetJob);
app.get('/api/v1/jobs/:id/status', handleGetJob);
app.get('/api/v1/jobs/:id/progress', handleGetJob);
app.get('/api/v1/queues/:queueName/jobs/:id', handleGetJob);
app.get('/api/v1/queues/:queueName/jobs/:id/status', handleGetJob);
app.get('/api/v1/queues/:queueName/jobs/:id/progress', handleGetJob);
app.get('/jobs/:id/progress', handleGetJob);

// 3. LIST FAILED JOBS (DLQ AUDIT)

async function handleListFailedJobs(req: Request, res: Response) {
    try {
        const page = Math.max(1, parseInt(req.query.page as string, 10) || 1);
        const limit = Math.min(100, Math.max(1, parseInt(req.query.limit as string, 10) || 20));
        const typeFilter = req.query.type as string | undefined;

        const totalFailed = await queue.getFailedCount();
        const start = (page - 1) * limit;
        const end = start + limit - 1;

        const failedJobs: Job[] = await queue.getFailed(start, end);

        const data = failedJobs
            .filter((j) => !typeFilter || j.name === typeFilter)
            .map((j) => {
                const poison = isPoisonPill(j);
                return {
                    jobId: j.id,
                    name: j.name,
                    attemptsMade: j.attemptsMade,
                    failedReason: j.failedReason,
                    stackTrace: j.stacktrace?.[0] ?? null,
                    data: j.data,
                    classification: poison ? 'POISON_PILL' : 'TRANSIENT_EXHAUSTED',
                    enqueuedAt: new Date(j.timestamp).toISOString(),
                    failedAt: j.finishedOn ? new Date(j.finishedOn).toISOString() : null,
                };
            });

        return res.json({
            queue: queue.name,
            pagination: {
                total: totalFailed,
                page,
                limit,
                totalPages: Math.ceil(totalFailed / limit),
            },
            data,
        });
    } catch (error: unknown) {
        return res.status(500).json({ error: 'Internal Server Error', details: getErrorMessage(error) });
    }
}

app.get('/api/v1/dlq/jobs', handleListFailedJobs);
app.get('/api/v1/queues/:queueName/dlq/jobs', handleListFailedJobs);


// 4. MANUALLY RETRY FROM DLQ

// 4A. Single Job Retry
async function handleRetryJob(req: Request, res: Response) {
    try {
        const rawId = req.params.id;
        const jobId = Array.isArray(rawId) ? rawId[0] : rawId;

        const job = await queue.getJob(jobId);
        if (!job) {
            return res.status(404).json({
                error: 'Not Found',
                message: `Job ${jobId} not found.`,
            });
        }

        const state = await job.getState();
        if (state !== 'failed') {
            return res.status(400).json({
                error: 'Bad Request',
                message: `Job ${jobId} is currently in "${state}" state, not "failed". Only failed jobs can be replayed.`,
            });
        }

        // BullMQ native retry transitions job back to wait/prioritized
        await job.retry();

        return res.json({
            jobId: job.id,
            previousState: 'failed',
            currentState: 'waiting',
            reEnqueuedAt: new Date().toISOString(),
        });
    } catch (error: unknown) {
        return res.status(500).json({ error: 'Internal Server Error', details: getErrorMessage(error) });
    }
}

app.post('/api/v1/dlq/jobs/:id/retry', ingressLimiter, handleRetryJob);
app.post('/api/v1/queues/:queueName/dlq/jobs/:id/retry', ingressLimiter, handleRetryJob);

// 4B. Batch DLQ Replay via ReplayService (Redlock protected)
async function handleBatchRetry(req: Request, res: Response) {
    try {
        const { maxReplays = 3, batchSize = 100 } = req.body || {};

        const report = await inspectAndReplayFailedJobs(queue, {
            maxReplays,
            batchSize,
        });

        return res.status(200).json({
            status: 'COMPLETED',
            report,
        });
    } catch (error: unknown) {
        return res.status(500).json({
            error: 'Batch Replay Failed',
            details: getErrorMessage(error),
        });
    }
}

app.post('/api/v1/dlq/retry-batch', ingressLimiter, handleBatchRetry);
app.post('/api/v1/queues/:queueName/dlq/retry-batch', ingressLimiter, handleBatchRetry);

// 5. QUEUE METRICS & DEPTH TELEMETRY
async function handleGetQueueMetrics(_req: Request, res: Response) {
    try {
        if (redisConnection.status !== 'ready') {
            return res.status(503).json({
                error: 'Service Unavailable',
                message: 'Queue broker is offline or reconnecting.',
            });
        }

        const counts = await queue.getJobCounts(
            'waiting',
            'active',
            'completed',
            'failed',
            'delayed',
            'prioritized'
        );

        const totalWaiting = (counts.waiting || 0) + (counts.prioritized || 0);
        const queueDepth = totalWaiting + (counts.delayed || 0);

        return res.json({
            queue: queue.name,
            timestamp: new Date().toISOString(),
            queueDepth,
            metrics: {
                active: counts.active || 0,
                waiting: totalWaiting,
                delayed: counts.delayed || 0,
                failed: counts.failed || 0,
                completed: counts.completed || 0,
                paused: counts.paused || 0,
            },
        });
    } catch (error: unknown) {
        return res.status(500).json({
            error: 'Internal Server Error',
            message: 'Failed to retrieve queue metrics',
            details: getErrorMessage(error),
        });
    }
}

app.get('/api/v1/metrics', handleGetQueueMetrics);
app.get('/api/v1/queues/:queueName/metrics', handleGetQueueMetrics);

/**
 * 6. REAL-TIME SERVER-SENT EVENTS (SSE) TELEMETRY STREAM
 * Pushes sub-millisecond job state transitions and metrics snapshots to connected browsers.
 */
app.get('/api/v1/stream', async (req: Request, res: Response) => {
    if (sseClients.size >= MAX_SSE_CLIENTS) {
        return res.status(429).json({
            error: 'Too Many Requests',
            message: 'Maximum concurrent real-time monitor stream connections reached (50).',
        });
    }

    res.writeHead(200, {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache, no-transform',
        'Connection': 'keep-alive',
        'X-Accel-Buffering': 'no',
    });
    res.flushHeaders?.();

    sseClients.add(res);

    // Immediate full metrics snapshot on connect
    try {
        const counts = await queue.getJobCounts('waiting', 'active', 'completed', 'failed', 'delayed', 'prioritized');
        const totalWaiting = (counts.waiting || 0) + (counts.prioritized || 0);
        res.write(`event: snapshot\ndata: ${JSON.stringify({
            metrics: {
                active: counts.active || 0,
                waiting: totalWaiting,
                delayed: counts.delayed || 0,
                failed: counts.failed || 0,
                completed: counts.completed || 0,
                paused: counts.paused || 0,
            },
        })}\n\n`);
    } catch (err: unknown) {
        console.warn('[SSE Stream] Failed to send initial metrics snapshot:', getErrorMessage(err));
    }

    req.on('close', () => {
        sseClients.delete(res);
    });
});

// Global unhandled error handler
app.use((err: unknown, _req: Request, res: Response, _next: NextFunction) => {
    console.error('Unhandled API Error:', err);
    res.status(500).json({
        error: 'Internal Server Error',
        message: getErrorMessage(err) || 'An unexpected error occurred.',
    });
});

export function startServer(port: number = 3000): Server {
    return app.listen(port, () => {
        console.log(`[Qrew API] REST API layer listening on http://localhost:${port}`);
    });
}

// Start standalone if executed directly
if (require.main === module) {
    startServer(3000);
}
