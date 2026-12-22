import 'package:flutter/services.dart';
import 'package:flutter_openim_sdk/flutter_openim_sdk.dart';
import 'package:flutter_openim_sdk/src/rust_channel.dart';

class OpenIM {
  static const version = '3.8.3+hotfix.14';

  static final MethodChannel _channel = RustOpenimChannel();

  static final iMManager = IMManager(_channel);

  OpenIM._();
}
