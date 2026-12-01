import Foundation
import PostHog

// Only the Rust integration test's disposable loopback collector should receive these events.
guard CommandLine.arguments.count == 2,
      let host = URL(string: CommandLine.arguments[1]),
      host.scheme == "http", host.host == "127.0.0.1"
else { fatalError("Expected the loopback Hogflare fixture URL") }

let config = PostHogConfig(projectToken: "phc_ios_fixture", host: host.absoluteString)
config.captureApplicationLifecycleEvents = false
config.captureScreenViews = false
config.enableSwizzling = false
config.preloadFeatureFlags = false
config.flushAt = 1
let sdk = PostHogSDK.with(config)
sdk.capture("ios_checkout", distinctId: "ios-sdk-user", properties: ["seats": 3])
sdk.flush()

// flush() schedules asynchronous work. Keep the simulator process alive for delivery.
RunLoop.main.run(until: Date(timeIntervalSinceNow: 20))
sdk.close()
