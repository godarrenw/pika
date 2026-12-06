import AppKit

// Dedicated local entry point. Only AppKit's normal Paste action handles the clipboard.
let app = NSApplication.shared
app.setActivationPolicy(.regular)
let menu = NSMenu()
let appItem = NSMenuItem()
menu.addItem(appItem)
appItem.submenu = NSMenu(title: "PikaBind")
let editItem = NSMenuItem()
menu.addItem(editItem)
let edit = NSMenu(title: "Edit")
edit.addItem(withTitle: "Paste", action: #selector(NSText.paste(_:)), keyEquivalent: "v")
editItem.submenu = edit
app.mainMenu = menu

func showPanel() {
    let panel = NSAlert()
    panel.messageText = "绑定 Pika 飞书 Webhook"
    panel.informativeText = "将 Orca 卡片复制的地址粘贴到隐藏输入框。此操作只绑定地址。"
    let field = NSSecureTextField(frame: NSRect(x: 0, y: 0, width: 360, height: 26))
    field.setAccessibilityLabel("Pika Webhook 隐藏输入框")
    panel.accessoryView = field
    panel.addButton(withTitle: "绑定")
    panel.addButton(withTitle: "取消")
    panel.window.initialFirstResponder = field
    app.activate(ignoringOtherApps: true)
    if panel.runModal() == .alertFirstButtonReturn {
        if field.stringValue.isEmpty {
            let result = NSAlert()
            result.messageText = "隐藏输入框为空，地址尚未绑定"
            result.informativeText = "请从「飞书群 @Pika」卡片重新复制地址。"
            result.runModal()
            return
        }
        let script = Bundle.main.bundleURL.deletingLastPathComponent().appendingPathComponent("bridge.py")
        let child = Process()
        child.executableURL = URL(fileURLWithPath: "/usr/bin/python3")
        child.arguments = ["-B", script.path, "bind-from-panel"]
        let pipe = Pipe()
        child.standardInput = pipe
        child.standardError = FileHandle.nullDevice
        child.standardOutput = FileHandle.nullDevice
        var success = false
        do {
            try child.run()
            let value = Data(field.stringValue.utf8)
            field.stringValue = ""
            if value.count <= 8192 {
                pipe.fileHandleForWriting.write(value)
            }
            pipe.fileHandleForWriting.closeFile()
            child.waitUntilExit()
            success = child.terminationStatus == 0
        } catch {
            field.stringValue = ""
        }
        let result = NSAlert()
        result.messageText = success ? "Pika Webhook 已绑定" : "Pika Webhook 未绑定"
        result.informativeText = success ? "地址已保存在本机。" : "请从「飞书群 @Pika」卡片重新复制地址。"
        result.addButton(withTitle: "完成")
        result.runModal()
    }
}

DispatchQueue.main.async {
    showPanel()
    app.terminate(nil)
}
app.run()
