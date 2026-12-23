# openim-sdk-flutter-rust

[English](./README.md)

基于 [`openim-sdk-rust`](../openim-sdk-rust)（`flutter_rust_bridge`）的 OpenIM Flutter SDK，已移除 Go/gomobile 原生核心。

- Dart 包名为 `flutter_openim_sdk_rust`。
- Android / iOS 插件仅保留空壳（返回 `notImplemented()`），全部调用经由 `RustOpenimChannel` → `openim_ffi`。

## 快速接入

```yaml
# pubspec.yaml（本地路径）
dependency_overrides:
  flutter_openim_sdk_rust:
    path: ../openim-sdk-flutter-rust
```

```dart
import 'package:flutter_openim_sdk_rust/flutter_openim_sdk_rust.dart';

await OpenIM.iMManager.initSDK(
  platformID: IMPlatform.ios,
  apiAddr: 'http://127.0.0.1:10002',
  wsAddr: 'ws://127.0.0.1:10001',
  dataDir: appDocDir,
  listener: OnConnectListener(onConnectSuccess: () {}),
);
await OpenIM.iMManager.login(userID: userID, token: token);
```

## 注意

- **生成代码**：`lib/src/rust/` 由 `flutter_rust_bridge_codegen` 生成，不要手改。
- **协议许可**：沿用上游 OpenIM 的 AGPL-3.0-or-later / 商业双许可。

