import Foundation
import Combine
import UIKit
import MWDATCore
import MWDATCamera

@MainActor
class RayBanManager: NSObject, ObservableObject, FrameSource {

    // MARK: - FrameSource Protocol

    @Published var latestFrame: Data?
    @Published var latestImage: UIImage?
    @Published private(set) var isRunning: Bool = false
    @Published private(set) var connectionStatus: FrameSourceStatus = .disconnected
    @Published var frameCount: Int = 0

    let sourceType: FrameSourceType = .rayBan

    // MARK: - State

    @Published var glassesName: String = "Not Connected"
    @Published var hasActiveDevice: Bool = false
    @Published var registrationState: String = "unregistered"
    @Published var isRegistered: Bool = false

    // DAT SDK (1.x): a DeviceSession owns the connection, a Camera capability owns the stream
    private var deviceSession: DeviceSession?
    private var camera: MWDATCamera.Camera?
    private var deviceSelector: AutoDeviceSelector?
    private let sessionTokens = ListenerTokenBag()
    private let streamTokens = ListenerTokenBag()
    private var deviceMonitorTask: Task<Void, Never>?
    private var registrationTask: Task<Void, Never>?

    private var frameInterval: TimeInterval = 1.0
    private var jpegQuality: CGFloat = 0.5
    private var lastCaptureTime: Date = .distantPast

    // MARK: - Configuration

    func configure(frameInterval: TimeInterval = 1.0, jpegQuality: CGFloat = 0.5) {
        self.frameInterval = frameInterval
        self.jpegQuality = jpegQuality
    }

    // MARK: - Registration (MUST complete before streaming)

    func startMonitoringRegistration() {
        let wearables = Wearables.shared
        registrationTask = Task { @MainActor in
            for await state in wearables.registrationStateStream() {
                switch state {
                case .registered:
                    self.registrationState = "registered"
                    self.isRegistered = true
                    print("[RayBan] Registration complete")
                case .registering:
                    self.registrationState = "registering"
                    print("[RayBan] Registration in progress...")
                case .available, .unavailable:
                    self.registrationState = "unregistered"
                    self.isRegistered = false
                    print("[RayBan] Not registered")
                @unknown default:
                    break
                }
            }
        }

        // Check current state
        let currentState = wearables.registrationState
        switch currentState {
        case .registered:
            isRegistered = true
            registrationState = "registered"
        case .registering:
            registrationState = "registering"
        case .available, .unavailable:
            registrationState = "unregistered"
        @unknown default:
            break
        }
    }

    func register() async {
        guard !isRegistered else {
            print("[RayBan] Already registered")
            return
        }

        do {
            print("[RayBan] Starting registration with Meta AI...")
            connectionStatus = .connecting
            try await Wearables.shared.startRegistration()
        } catch {
            print("[RayBan] Registration error: \(error)")
            connectionStatus = .error("Registration failed: \(error.localizedDescription)")
        }
    }

    // MARK: - FrameSource Implementation

    func start() throws {
        guard !isRunning, deviceSession == nil else { return }

        // Re-check registration state directly from SDK
        let currentState = Wearables.shared.registrationState
        if currentState == .registered {
            isRegistered = true
            registrationState = "registered"
        }

        guard isRegistered else {
            print("[RayBan] Not registered (state: \(currentState)) — starting registration first")
            connectionStatus = .error("Tap 'Connect Glasses' in Settings to register with Meta AI first")
            Task { await register() }
            return
        }

        connectionStatus = .connecting
        print("[RayBan] Starting device session...")

        let wearables = Wearables.shared
        let selector = AutoDeviceSelector(wearables: wearables)
        self.deviceSelector = selector

        // Monitor device availability
        deviceMonitorTask = Task { @MainActor [weak self] in
            for await device in selector.activeDeviceStream() {
                guard let self else { return }
                self.hasActiveDevice = device != nil
                self.glassesName = device != nil ? "Ray-Ban Meta" : "No Device"
                print("[RayBan] \(device != nil ? "Device active" : "No active device")")
            }
        }

        do {
            let session = try wearables.createSession(deviceSelector: selector)
            self.deviceSession = session

            session.statePublisher.listen { [weak self] state in
                Task { @MainActor [weak self] in self?.handleSessionState(state) }
            }.store(in: sessionTokens)

            session.errorPublisher.listen { [weak self] error in
                Task { @MainActor [weak self] in
                    print("[RayBan] Session error: \(error)")
                    self?.connectionStatus = .error(error.localizedDescription)
                }
            }.store(in: sessionTokens)

            try session.start()
        } catch {
            print("[RayBan] Could not start session: \(error)")
            teardown()
            connectionStatus = .error("Could not start glasses session: \(error.localizedDescription)")
        }
    }

    private func handleSessionState(_ state: DeviceSessionState) {
        print("[RayBan] Session state: \(state)")
        switch state {
        case .started:
            Task { await beginStream() }
        case .stopped:
            let previous = connectionStatus
            teardown()
            if case .error = previous { connectionStatus = previous }
        case .idle, .starting, .paused, .stopping:
            connectionStatus = .connecting
        @unknown default:
            break
        }
    }

    private func beginStream() async {
        guard let session = deviceSession, camera == nil else { return }

        // Camera permission is granted in the Meta AI app
        do {
            let wearables = Wearables.shared
            var status = try await wearables.checkPermissionStatus(.camera)
            print("[RayBan] Camera permission status: \(status)")
            if status != .granted {
                print("[RayBan] Requesting camera permission (will open Meta AI)...")
                status = try await wearables.requestPermission(.camera)
            }
            guard status == .granted else {
                connectionStatus = .error("Camera permission denied. Grant in Meta AI app.")
                return
            }
        } catch {
            // Try the stream anyway. Developer Mode can bypass the permission flow.
            print("[RayBan] Permission error: \(error). Trying the stream anyway.")
        }

        guard deviceSession === session, camera == nil else { return }

        // We only send about one frame per second to Claude, so a modest frame rate is enough
        let config = StreamConfiguration(videoCodec: .raw, resolution: .high, frameRate: 15)
        do {
            guard let newCamera = try session.addCamera(config: config) else {
                connectionStatus = .error("Couldn't create the glasses camera. Try again.")
                return
            }
            camera = newCamera
            let stream = newCamera.stream

            stream.statePublisher.listen { [weak self] state in
                Task { @MainActor [weak self] in self?.handleStreamState(state) }
            }.store(in: streamTokens)

            stream.videoFramePublisher.listen { [weak self] (videoFrame: VideoFrame) in
                Task { @MainActor [weak self] in
                    guard let self else { return }
                    guard let uiImage = videoFrame.makeUIImage() else { return }

                    // Always update preview
                    self.latestImage = uiImage
                    self.frameCount += 1

                    // Throttle JPEG for Claude
                    let now = Date()
                    if now.timeIntervalSince(self.lastCaptureTime) >= self.frameInterval {
                        self.lastCaptureTime = now
                        if let jpegData = uiImage.jpegData(compressionQuality: self.jpegQuality) {
                            self.latestFrame = jpegData
                        }
                    }
                }
            }.store(in: streamTokens)

            stream.errorPublisher.listen { [weak self] (error: StreamError) in
                Task { @MainActor [weak self] in
                    guard let self else { return }
                    let msg = self.formatError(error)
                    print("[RayBan] Stream error: \(msg)")
                    self.connectionStatus = .error(msg)
                }
            }.store(in: streamTokens)

            stream.start()
            print("[RayBan] Stream start requested")
        } catch {
            camera = nil
            connectionStatus = .error("Couldn't start the glasses camera: \(error.localizedDescription)")
        }
    }

    private func handleStreamState(_ state: StreamState) {
        print("[RayBan] Stream state: \(state)")
        switch state {
        case .streaming:
            isRunning = true
            connectionStatus = .connected
        case .stopped:
            isRunning = false
            streamTokens.clear()
            camera = nil
            if case .error = connectionStatus {} else { connectionStatus = .disconnected }
        case .waitingForDevice, .starting, .stopping, .paused:
            connectionStatus = .connecting
        @unknown default:
            break
        }
    }

    func stop() {
        camera?.stop()
        deviceSession?.stop()
        teardown()
    }

    private func teardown() {
        streamTokens.clear()
        sessionTokens.clear()
        camera = nil
        deviceSession = nil
        deviceMonitorTask?.cancel()
        deviceMonitorTask = nil
        deviceSelector = nil
        isRunning = false
        connectionStatus = .disconnected
        latestFrame = nil
        latestImage = nil
        glassesName = "Not Connected"
        hasActiveDevice = false
    }

    func consumeFrame() -> Data? {
        return latestFrame
    }

    func cleanup() {
        stop()
        registrationTask?.cancel()
        registrationTask = nil
    }

    // MARK: - Error Formatting

    private func formatError(_ error: StreamError) -> String {
        switch error {
        case .deviceNotFound: return "Glasses not found. Power on and open hinges."
        case .deviceNotConnected: return "Glasses disconnected. Check Bluetooth."
        case .permissionDenied: return "Camera permission denied. Grant in Meta AI app Settings."
        case .hingesClosed: return "Open the glasses hinges to stream."
        case .thermalHot: return "Glasses are too hot. Streaming paused."
        case .batteryLow: return "Glasses battery is too low to stream."
        case .peakPowerLimit: return "Glasses hit a power limit. Try again in a moment."
        case .timeout: return "Connection timed out. Try again."
        case .videoStreamingError: return "Video stream failed. Restart app."
        case .audioStreamingError: return "Audio stream failed. Restart app."
        case .photoCaptureFailed: return "Photo capture failed."
        case .internalError: return "Internal SDK error. Restart app."
        @unknown default: return "Unknown glasses error."
        }
    }
}
