// swift-tools-version: 6.2
import PackageDescription

let package = Package(
    name: "HogflareMobileCapture",
    platforms: [.iOS(.v15)],
    dependencies: [
        .package(url: "https://github.com/PostHog/posthog-ios.git", exact: "4.2.1", traits: [])
    ],
    targets: [
        .executableTarget(
            name: "HogflareMobileCapture",
            dependencies: [.product(name: "PostHog", package: "posthog-ios")]
        )
    ]
)
