import Foundation

@main
struct BindingRoundtrip {
    static func main() throws {
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: false)
        defer { try? FileManager.default.removeItem(at: directory) }
        let path = directory.appendingPathComponent("memory.sqlite3").path
        let identifier: String
        do {
            let store = try MemoryStore.open(path: path)
            identifier = try store.recordSource(
                content: "Swift persistence check", channel: "test", actorId: nil, occurredAtMs: nil
            )
        }
        let reopened = try MemoryStore.open(path: path)
        let matches = try reopened.recall(query: "persistence", limit: 1)
        guard matches.first?.sourceId == identifier else {
            throw CocoaError(.fileReadCorruptFile)
        }
        print("Swift-to-Rust SQLite persistence and recall passed.")
    }
}
