import 'package:flutter/services.dart';
import 'package:flutter_openim_sdk_rust/flutter_openim_sdk_rust.dart';
import 'package:flutter_openim_sdk_rust/src/rust_channel.dart';

class OpenIM {
  static const version = '3.8.3+rust.1';

  static final MethodChannel _channel = RustOpenimChannel();

  static final iMManager = IMManager(_channel);

  OpenIM._();
}
