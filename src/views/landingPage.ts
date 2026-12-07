/**
 * Renders the Qrew Engine developer UI using HTML + Tailwind CSS (CDN) and Lucide icons.
 * Strictly adheres to the Slate + Electric Blue (blue-500) Two-Color Design System.
 */
export function renderQrewLandingPage(): string {
  return `<!DOCTYPE html>
<html lang="en" class="dark">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Qrew · Distributed Asynchronous Job Queue Engine</title>
  <link rel="preconnect" href="https://fonts.googleapis.com" />
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin />
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@400;500;600&display=swap" rel="stylesheet" />
  <script src="https://cdn.tailwindcss.com"></script>
  <script>
    tailwind.config = {
      darkMode: 'class',
      theme: {
        extend: {
          fontFamily: {
            sans: ['Inter', '-apple-system', 'BlinkMacSystemFont', 'sans-serif'],
            mono: ['JetBrains Mono', 'ui-monospace', 'SFMono-Regular', 'monospace'],
          },
        },
      },
    };
  </script>
  <script src="https://unpkg.com/lucide@latest"></script>
  <style>
    @keyframes spin {
      to { transform: rotate(360deg); }
    }
    .animate-spin-slow {
      animation: spin 1s linear infinite;
    }
    body {
      font-feature-settings: "cv02", "cv03", "cv04", "cv11";
    }
    .log-ts { color: #64748b; }
    .log-info { color: #cbd5e1; }
    .log-success { color: #60a5fa; }
    .log-warn { color: #e2e8f0; font-weight: 500; }
    .log-err { color: #ffffff; font-weight: 600; }
  </style>
</head>
<body class="min-h-screen bg-slate-950 text-slate-300 antialiased selection:bg-blue-500/30 selection:text-white">
  <!-- Subtle ambient radial backdrop -->
  <div class="pointer-events-none fixed inset-0 -z-10 overflow-hidden">
    <div class="absolute -top-40 left-1/2 h-[420px] w-[760px] -translate-x-1/2 rounded-full bg-blue-500/10 blur-[120px]"></div>
  </div>

  <div class="mx-auto max-w-5xl px-4 py-8 sm:px-6 sm:py-12">
    <!-- Header -->
    <header class="flex flex-col gap-5 border-b border-slate-800 pb-7 sm:flex-row sm:items-center sm:justify-between">
      <div class="flex items-center gap-3.5">
        <div class="flex h-11 w-11 shrink-0 items-center justify-center rounded-xl bg-blue-500 text-white shadow-lg shadow-blue-500/20 ring-1 ring-white/15">
          <i data-lucide="layers" class="h-5 w-5"></i>
        </div>
        <div>
          <div class="flex items-center gap-2.5">
            <h1 class="text-xl font-bold tracking-tight text-white sm:text-2xl">Qrew Engine</h1>
            <span class="hidden rounded-full border border-slate-800 bg-slate-900 px-2 py-0.5 font-mono text-[10px] font-medium text-blue-500 sm:inline-flex">
              v1.0
            </span>
          </div>
          <p class="mt-0.5 text-xs text-slate-500 sm:text-sm">
            Production Asynchronous Job Engine · Redis ZSET · Neon Postgres · Express RBAC
          </p>
        </div>
      </div>

      <!-- Minimal Ghost Action Buttons -->
      <nav aria-label="Primary Links" class="flex flex-wrap items-center gap-2">
        <span
          id="broker-status"
          class="inline-flex items-center gap-2 rounded-lg border border-slate-800 bg-transparent px-3 py-1.5 font-mono text-xs font-medium text-slate-300"
        >
          <span class="h-1.5 w-1.5 rounded-full bg-blue-500 shadow-[0_0_8px_rgba(59,130,246,0.75)]"></span>
          Broker Connected
        </span>
        <a
          href="/health"
          target="_blank"
          rel="noreferrer"
          class="inline-flex items-center gap-1.5 rounded-lg border border-slate-800 bg-transparent px-3 py-1.5 font-mono text-xs font-medium text-slate-300 transition-colors hover:bg-slate-800 hover:text-white"
        >
          <i data-lucide="activity" class="h-3.5 w-3.5 text-slate-500"></i>
          /health
        </a>
        <a
          href="/api/v1/metrics"
          target="_blank"
          rel="noreferrer"
          class="inline-flex items-center gap-1.5 rounded-lg border border-slate-800 bg-transparent px-3 py-1.5 font-mono text-xs font-medium text-slate-300 transition-colors hover:bg-slate-800 hover:text-white"
        >
          <i data-lucide="bar-chart-2" class="h-3.5 w-3.5 text-slate-500"></i>
          /api/v1/metrics
        </a>
      </nav>
    </header>

    <main class="mt-8 space-y-6">
      <!-- Real-Time Telemetry Metrics -->
      <section aria-label="Queue Metrics" class="grid grid-cols-2 gap-3 sm:grid-cols-3 lg:grid-cols-5">
        <div class="rounded-xl border border-slate-800 bg-slate-900/50 p-4">
          <div class="flex items-center justify-between">
            <span class="text-[11px] font-medium uppercase tracking-wider text-slate-500">Active</span>
            <i data-lucide="play" class="h-3.5 w-3.5 text-blue-500"></i>
          </div>
          <div id="stat-active" class="mt-2 font-mono text-2xl font-bold tabular-nums text-blue-500">-</div>
        </div>

        <div class="rounded-xl border border-slate-800 bg-slate-900/50 p-4">
          <div class="flex items-center justify-between">
            <span class="text-[11px] font-medium uppercase tracking-wider text-slate-500">Waiting</span>
            <i data-lucide="clock" class="h-3.5 w-3.5 text-slate-500"></i>
          </div>
          <div id="stat-waiting" class="mt-2 font-mono text-2xl font-bold tabular-nums text-white">-</div>
        </div>

        <div class="rounded-xl border border-slate-800 bg-slate-900/50 p-4" title="Older jobs evicted via removeOnComplete: 100.">
          <div class="flex items-center justify-between">
            <span class="text-[11px] font-medium uppercase tracking-wider text-slate-500">Completed</span>
            <i data-lucide="check-circle-2" class="h-3.5 w-3.5 text-slate-500"></i>
          </div>
          <div id="stat-completed" class="mt-2 font-mono text-2xl font-bold tabular-nums text-white">-</div>
          <p class="mt-1 text-[10px] leading-tight text-slate-500">Last 100 retained</p>
        </div>

        <div class="rounded-xl border border-slate-800 bg-slate-900/50 p-4">
          <div class="flex items-center justify-between">
            <span class="text-[11px] font-medium uppercase tracking-wider text-slate-500">Dead Letter</span>
            <i data-lucide="shield-alert" class="h-3.5 w-3.5 text-slate-500"></i>
          </div>
          <div id="stat-failed" class="mt-2 font-mono text-2xl font-bold tabular-nums text-white">-</div>
        </div>

        <div class="col-span-2 rounded-xl border border-slate-800 bg-slate-900/50 p-4 sm:col-span-1">
          <div class="flex items-center justify-between">
            <span class="text-[11px] font-medium uppercase tracking-wider text-slate-500">Delayed</span>
            <i data-lucide="timer" class="h-3.5 w-3.5 text-slate-500"></i>
          </div>
          <div id="stat-delayed" class="mt-2 font-mono text-2xl font-bold tabular-nums text-white">-</div>
        </div>
      </section>

      <!-- Observability & Dashboards -->
      <section class="rounded-xl border border-slate-800 bg-slate-900/50 p-5 sm:p-7">
        <div class="mb-4 flex items-center justify-between border-b border-slate-800 pb-4">
          <div>
            <h2 class="text-base font-semibold tracking-tight text-white sm:text-lg">
              Observability &amp; Dashboards
            </h2>
            <p class="mt-0.5 text-xs text-slate-500 sm:text-sm">
              Role-partitioned Bull Board consoles protected by Express Basic Auth RBAC.
            </p>
          </div>
          <i data-lucide="layout-dashboard" class="h-4 w-4 text-slate-500"></i>
        </div>

        <div class="grid gap-3 sm:grid-cols-2">
          <a
            href="/user/queues"
            target="_blank"
            rel="noreferrer"
            class="group flex flex-col justify-between rounded-xl border border-slate-800 bg-slate-950 p-4 transition-colors hover:border-blue-500/60 hover:bg-slate-900"
          >
            <div>
              <div class="flex items-center justify-between">
                <span class="inline-flex items-center gap-2 text-sm font-semibold text-white">
                  <i data-lucide="eye" class="h-4 w-4 text-blue-500"></i>
                  Viewer Dashboard
                </span>
                <i data-lucide="external-link" class="h-3.5 w-3.5 text-slate-500 transition-colors group-hover:text-blue-500"></i>
              </div>
              <p class="mt-1.5 text-xs leading-relaxed text-slate-400">
                Read-only role partitioned Bull Board telemetry. Default-deny RBAC prevents mutations.
              </p>
            </div>
            <span class="mt-4 inline-flex w-fit items-center gap-1.5 rounded-md border border-slate-800 bg-slate-900 px-2.5 py-1 font-mono text-[11px] text-slate-300">
              <i data-lucide="key-round" class="h-3 w-3 text-blue-500"></i>
              viewer · demo_viewer_pass
            </span>
          </a>

          <a
            href="/admin/queues"
            target="_blank"
            rel="noreferrer"
            class="group flex flex-col justify-between rounded-xl border border-slate-800 bg-slate-950 p-4 transition-colors hover:border-blue-500/60 hover:bg-slate-900"
          >
            <div>
              <div class="flex items-center justify-between">
                <span class="inline-flex items-center gap-2 text-sm font-semibold text-white">
                  <i data-lucide="shield-check" class="h-4 w-4 text-blue-500"></i>
                  Admin Console
                </span>
                <i data-lucide="external-link" class="h-3.5 w-3.5 text-slate-500 transition-colors group-hover:text-blue-500"></i>
              </div>
              <p class="mt-1.5 text-xs leading-relaxed text-slate-400">
                Full queue management interface. Supports retry mutations, pause/resume, and DLQ replay.
              </p>
            </div>
            <span class="mt-4 inline-flex w-fit items-center gap-1.5 rounded-md border border-slate-800 bg-slate-900 px-2.5 py-1 font-mono text-[11px] text-slate-300">
              <i data-lucide="key-round" class="h-3 w-3 text-blue-500"></i>
              admin · demo_admin_pass
            </span>
          </a>
        </div>
      </section>

      <!-- Interactive Job Dispatcher -->
      <section class="rounded-xl border border-slate-800 bg-slate-900/50 p-5 sm:p-7">
        <div class="mb-4 flex flex-col gap-1 border-b border-slate-800 pb-4 sm:flex-row sm:items-end sm:justify-between">
          <div>
            <h2 class="text-base font-semibold tracking-tight text-white sm:text-lg">
              Interactive Job Dispatcher
            </h2>
            <p class="mt-0.5 text-xs text-slate-500 sm:text-sm">
              Enqueue prioritized workloads onto Redis ZSET and observe real-time SSE worker execution.
            </p>
          </div>
          <span class="font-mono text-[11px] text-slate-500">POST /api/v1/jobs</span>
        </div>

        <div class="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
          <button
            type="button"
            onclick="dispatch('notification', { userId: 'usr_77', message: 'Your OTP is 849201', channel: 'sms' }, 1)"
            class="flex flex-col gap-2 rounded-xl border border-slate-800 bg-slate-950 p-4 text-left transition-colors hover:border-blue-500/60 hover:bg-slate-900"
          >
            <div class="flex w-full items-center justify-between gap-2">
              <span class="inline-flex items-center gap-2 text-sm font-semibold text-white">
                <i data-lucide="zap" class="h-4 w-4 text-blue-500"></i>
                Critical OTP
              </span>
              <span class="rounded bg-blue-500 px-1.5 py-0.5 font-mono text-[10px] font-semibold uppercase text-white">
                P1
              </span>
            </div>
            <span class="text-xs leading-relaxed text-slate-400">
              Preempts lower tiers via Redis ZSET. Fast recovery with low-jitter backoff.
            </span>
          </button>

          <button
            type="button"
            onclick="dispatch('email', { to: 'recruiter@example.com', subject: 'Welcome to Qrew', body: 'Test asynchronous batch email' }, 2)"
            class="flex flex-col gap-2 rounded-xl border border-slate-800 bg-slate-950 p-4 text-left transition-colors hover:border-blue-500/60 hover:bg-slate-900"
          >
            <div class="flex w-full items-center justify-between gap-2">
              <span class="inline-flex items-center gap-2 text-sm font-semibold text-white">
                <i data-lucide="mail" class="h-4 w-4 text-blue-500"></i>
                Transactional Email
              </span>
              <span class="rounded border border-slate-800 bg-slate-900 px-1.5 py-0.5 font-mono text-[10px] font-semibold uppercase text-slate-300">
                P2
              </span>
            </div>
            <span class="text-xs leading-relaxed text-slate-400">
              Tiered exponential backoff with wide jitter to mitigate downstream rate limits.
            </span>
          </button>

          <button
            type="button"
            onclick="dispatch('image-processing', { imageUrl: 'https://example.com/banner.png', dimensions: { width: 1920, height: 1080 }, format: 'webp' }, 3)"
            class="flex flex-col gap-2 rounded-xl border border-slate-800 bg-slate-950 p-4 text-left transition-colors hover:border-blue-500/60 hover:bg-slate-900"
          >
            <div class="flex w-full items-center justify-between gap-2">
              <span class="inline-flex items-center gap-2 text-sm font-semibold text-white">
                <i data-lucide="image" class="h-4 w-4 text-blue-500"></i>
                Image Processing
              </span>
              <span class="rounded border border-slate-800 bg-slate-900 px-1.5 py-0.5 font-mono text-[10px] font-semibold uppercase text-slate-300">
                P3
              </span>
            </div>
            <span class="text-xs leading-relaxed text-slate-400">
              Heavy computation with dual-gate throttled progress reporting (0% &rarr; 100%).
            </span>
          </button>

          <button
            type="button"
            onclick="dispatch('email', { to: 'invalid-email-address', subject: 'Simulated Poison Pill', body: 'Payload deliberately triggers PoisonPillError' }, 2)"
            class="flex flex-col gap-2 rounded-xl border border-slate-800 bg-slate-950 p-4 text-left transition-colors hover:border-blue-500/60 hover:bg-slate-900"
          >
            <div class="flex w-full items-center justify-between gap-2">
              <span class="inline-flex items-center gap-2 text-sm font-semibold text-white">
                <i data-lucide="alert-triangle" class="h-4 w-4 text-blue-500"></i>
                Poison Pill
              </span>
              <span class="rounded border border-slate-800 bg-slate-900 px-1.5 py-0.5 font-mono text-[10px] font-semibold uppercase text-slate-300">
                DLQ
              </span>
            </div>
            <span class="text-xs leading-relaxed text-slate-400">
              UnrecoverableError quarantine. Skips retries directly into Dead Letter Queue.
            </span>
          </button>
        </div>
      </section>

      <!-- Real-Time Job Progress Tracker (Appears when active or in-flight) -->
      <section
        id="progress-container"
        style="display: none;"
        class="rounded-xl border border-slate-800 border-l-2 border-l-blue-500 bg-slate-900 p-5"
      >
        <div class="mb-2.5 flex items-center justify-between gap-2">
          <div class="flex items-center gap-2">
            <i data-lucide="loader-2" class="h-4 w-4 animate-spin-slow text-blue-500"></i>
            <span id="progress-title" class="text-sm font-semibold text-white">In-Flight Workload</span>
            <span id="progress-badge" class="rounded border border-slate-800 bg-slate-950 px-1.5 py-0.5 font-mono text-[10px] font-semibold uppercase text-slate-300">
              P3
            </span>
          </div>
          <span id="progress-percent" class="font-mono text-sm font-bold tabular-nums text-blue-500">0%</span>
        </div>
        <div class="h-2 w-full overflow-hidden rounded-full bg-slate-800">
          <div
            id="progress-bar-fill"
            class="h-full w-0 rounded-full bg-blue-500 transition-all duration-300"
          ></div>
        </div>
        <div class="mt-2 flex items-center justify-between font-mono text-[11px] text-slate-500">
          <span id="progress-sub">Job #... &bull; Processing chunks</span>
          <span id="progress-state" class="uppercase text-blue-500">active</span>
        </div>
      </section>

      <!-- Live Real-Time Dispatch Console -->
      <section class="rounded-xl border border-slate-800 bg-slate-900/50 p-5 sm:p-7">
        <div class="mb-3 flex items-center justify-between gap-2">
          <span class="inline-flex items-center gap-2 text-xs font-semibold uppercase tracking-wider text-slate-400">
            <i data-lucide="terminal" class="h-4 w-4 text-blue-500"></i>
            Live Real-Time Dispatch Console
          </span>
          <button
            type="button"
            onclick="clearLogs()"
            class="inline-flex items-center gap-1.5 rounded-lg border border-slate-800 bg-transparent px-2.5 py-1 text-xs font-medium text-slate-300 transition-colors hover:bg-slate-800 hover:text-white"
          >
            <i data-lucide="trash-2" class="h-3.5 w-3.5 text-slate-500"></i>
            Clear
          </button>
        </div>
        <pre
          id="console-log"
          class="max-h-60 overflow-x-auto overflow-y-auto rounded-lg border border-slate-800 bg-slate-950 p-4 font-mono text-xs leading-relaxed text-slate-300"
        ><span class="log-ts">[Ready]</span> Real-time SSE stream connected. Trigger any workload to observe sub-millisecond telemetry.</pre>
      </section>
    </main>

    <!-- Footer -->
    <footer class="mt-10 flex flex-col items-center justify-between gap-2 border-t border-slate-800 pt-6 text-center text-xs text-slate-500 sm:flex-row sm:text-left">
      <p>Qrew · Redis ZSET Priority Queue &amp; Dead Letter Replay</p>
      <p>SSE telemetry stream with automatic metric reconciliation</p>
    </footer>
  </div>

  <script>
    lucide.createIcons();

    const logEl = document.getElementById('console-log');
    function log(msg, type = 'info') {
      const ts = new Date().toLocaleTimeString();
      let colorClass = 'log-info';
      if (type === 'success') colorClass = 'log-success';
      if (type === 'warn') colorClass = 'log-warn';
      if (type === 'err') colorClass = 'log-err';

      const line = '<span class="log-ts">[' + ts + ']</span> <span class="' + colorClass + '">' + msg + '</span>\\n';
      logEl.innerHTML = line + logEl.innerHTML;
    }

    function clearLogs() {
      logEl.innerHTML = '<span class="log-ts">[Cleared]</span> Console buffer reset.\\n';
    }

    // Active State Visual Hold (Holds Active on UI for >= 750ms so 200ms jobs are visible)
    const visualActiveJobs = new Map();
    let serverActiveCount = 0;

    function updateActiveDisplay() {
      const displayed = Math.max(serverActiveCount, visualActiveJobs.size);
      document.getElementById('stat-active').textContent = displayed;
    }

    function holdActive(jobId) {
      visualActiveJobs.set(String(jobId), Date.now());
      updateActiveDisplay();
    }

    function releaseActive(jobId) {
      const idStr = String(jobId);
      const start = visualActiveJobs.get(idStr);
      const minHoldMs = 750;
      const elapsed = start ? (Date.now() - start) : minHoldMs;
      const remaining = Math.max(0, minHoldMs - elapsed);
      setTimeout(() => {
        visualActiveJobs.delete(idStr);
        updateActiveDisplay();
      }, remaining);
    }

    function applyMetrics(m) {
      if (!m) return;
      serverActiveCount = m.active || 0;
      updateActiveDisplay();
      document.getElementById('stat-waiting').textContent = m.waiting || 0;
      document.getElementById('stat-completed').textContent = m.completed || 0;
      document.getElementById('stat-failed').textContent = m.failed || 0;
      document.getElementById('stat-delayed').textContent = m.delayed || 0;
    }

    function setBrokerStatus(online) {
      const statusEl = document.getElementById('broker-status');
      if (online) {
        statusEl.className = 'inline-flex items-center gap-2 rounded-lg border border-slate-800 bg-transparent px-3 py-1.5 font-mono text-xs font-medium text-slate-300';
        statusEl.innerHTML = '<span class="h-1.5 w-1.5 rounded-full bg-blue-500 shadow-[0_0_8px_rgba(59,130,246,0.75)]"></span>Broker Connected (SSE Active)';
      } else {
        statusEl.className = 'inline-flex items-center gap-2 rounded-lg border border-slate-800 bg-transparent px-3 py-1.5 font-mono text-xs font-medium text-slate-500';
        statusEl.innerHTML = '<span class="h-1.5 w-1.5 rounded-full bg-slate-500"></span>Broker Reconnecting';
      }
    }

    // Progress Bar UI Management
    let activeProgressTimer = null;
    function updateProgressUI(jobId, pct) {
      const container = document.getElementById('progress-container');
      const bar = document.getElementById('progress-bar-fill');
      const txt = document.getElementById('progress-percent');
      const sub = document.getElementById('progress-sub');
      const state = document.getElementById('progress-state');
      if (activeProgressTimer) { clearTimeout(activeProgressTimer); activeProgressTimer = null; }

      container.style.display = 'block';
      bar.style.backgroundColor = '';
      bar.style.width = pct + '%';
      txt.textContent = pct + '%';
      sub.textContent = 'Job #' + jobId + ' \u2022 Processing multi-chunk workload';
      state.textContent = 'active';
      state.className = 'uppercase text-blue-500';
    }

    function completeProgressUI(jobId) {
      const bar = document.getElementById('progress-bar-fill');
      const txt = document.getElementById('progress-percent');
      const state = document.getElementById('progress-state');
      if (bar) bar.style.width = '100%';
      if (txt) txt.textContent = '100%';
      if (state) {
        state.textContent = 'completed';
        state.className = 'uppercase text-blue-400';
      }
      activeProgressTimer = setTimeout(() => {
        const container = document.getElementById('progress-container');
        if (container) container.style.display = 'none';
      }, 3000);
    }

    function failProgressUI(jobId, reason) {
      const bar = document.getElementById('progress-bar-fill');
      const state = document.getElementById('progress-state');
      if (bar) bar.style.backgroundColor = '#64748b';
      if (state) {
        state.textContent = 'failed';
        state.className = 'uppercase text-slate-300';
      }
      activeProgressTimer = setTimeout(() => {
        const container = document.getElementById('progress-container');
        if (container) container.style.display = 'none';
      }, 3500);
    }

    // Connect Real-Time SSE Stream
    let evtSource = null;
    function initSSE() {
      if (evtSource) {
        evtSource.close();
      }
      evtSource = new EventSource('/api/v1/stream');

      evtSource.addEventListener('snapshot', (e) => {
        try {
          const data = JSON.parse(e.data);
          applyMetrics(data.metrics);
          setBrokerStatus(true);
        } catch {}
      });

      evtSource.addEventListener('metrics', (e) => {
        try {
          const data = JSON.parse(e.data);
          applyMetrics(data);
        } catch {}
      });

      evtSource.addEventListener('waiting', (e) => {
        try {
          const data = JSON.parse(e.data);
          log('Queued &bull; Job #' + data.jobId + ' enqueued onto broker ZSET', 'info');
        } catch {}
      });

      evtSource.addEventListener('active', (e) => {
        try {
          const data = JSON.parse(e.data);
          holdActive(data.jobId);
          log('Worker Started &bull; Processing Job #' + data.jobId, 'info');
        } catch {}
      });

      evtSource.addEventListener('progress', (e) => {
        try {
          const data = JSON.parse(e.data);
          updateProgressUI(data.jobId, data.progress);
          log('Telemetry &bull; Job #' + data.jobId + ' progress: ' + data.progress + '%', 'info');
        } catch {}
      });

      evtSource.addEventListener('completed', (e) => {
        try {
          const data = JSON.parse(e.data);
          releaseActive(data.jobId);
          completeProgressUI(data.jobId);
          log('Completed &bull; Job #' + data.jobId + ' processed successfully', 'success');
        } catch {}
      });

      evtSource.addEventListener('failed', (e) => {
        try {
          const data = JSON.parse(e.data);
          releaseActive(data.jobId);
          failProgressUI(data.jobId, data.failedReason);
          log('DLQ Quarantined &bull; Job #' + data.jobId + ' failed: ' + (data.failedReason || 'Fatal Error'), 'err');
        } catch {}
      });

      evtSource.onopen = () => {
        setBrokerStatus(true);
      };

      evtSource.onerror = () => {
        setBrokerStatus(false);
      };
    }

    // Dispatcher API Trigger
    async function dispatch(type, payload, priority) {
      log("Enqueueing " + type + " (Priority " + priority + ")...", 'info');
      if (type === 'image-processing') {
        updateProgressUI('...', 0);
      }
      try {
        const res = await fetch('/api/v1/jobs', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ type, data: payload, priority })
        });
        const json = await res.json();
        if (res.status === 202) {
          log("Accepted (202) &bull; Job ID: #" + json.jobId + " &bull; Status: " + json.status, 'success');
        } else {
          log("Rejected (" + res.status + "): " + (json.message || JSON.stringify(json)), 'warn');
        }
      } catch (err) {
        log("Network Error: " + err.message, 'err');
      }
    }

    // Periodic Reconciliation (Poll every 1.5s as fallback/reconciliation)
    async function reconcileMetrics() {
      try {
        const res = await fetch('/api/v1/metrics');
        if (!res.ok) throw new Error('Status ' + res.status);
        const data = await res.json();
        applyMetrics(data.metrics);
        if (!evtSource || evtSource.readyState === EventSource.CLOSED) {
          initSSE();
        }
      } catch {
        setBrokerStatus(false);
      }
    }

    initSSE();
    setInterval(reconcileMetrics, 1500);
  </script>
</body>
</html>`;
}
