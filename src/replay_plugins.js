// Narrow the pinned recorder's plugin options before rrweb buffers an event.
// Ingestion repeats the filtering for cached and independently hosted SDKs.
(() => {
  const plugins = window.__PosthogExtensions__.rrwebPlugins;
  const consolePlugin = plugins.getRecordConsolePlugin;
  plugins.getRecordConsolePlugin = () => consolePlugin({ level: ["error"] });

  const networkPlugin = plugins.getRecordNetworkPlugin;
  plugins.getRecordNetworkPlugin = (options) =>
    networkPlugin({
      ...options,
      recordBody: false,
      recordHeaders: options.recordHeaders
        ? { request: false, response: false }
        : false,
      maskRequestFn(request) {
        const masked = options.maskRequestFn(request);
        if (!masked?.method || (masked.status > 0 && masked.status < 400))
          return;
        let path;
        try {
          path = new URL(masked.name, location.href).pathname;
        } catch {
          return;
        }
        return {
          method: masked.method,
          name: path,
          status: masked.status ?? 0,
          timestamp: masked.timestamp,
          duration: masked.duration,
          startTime: masked.startTime,
          endTime: masked.endTime,
        };
      },
    });
})();
