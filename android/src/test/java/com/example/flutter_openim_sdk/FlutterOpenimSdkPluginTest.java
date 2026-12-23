package io.openim.flutter_openim_sdk;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import io.flutter.plugin.common.MethodCall;
import io.flutter.plugin.common.MethodChannel;
import org.junit.Test;

/**
 * Unit tests for the stubbed {@link FlutterOpenimSdkPlugin}.
 * SDK calls are handled by RustOpenimChannel in Dart via openim_ffi.
 */
public class FlutterOpenimSdkPluginTest {
  @Test
  public void onMethodCall_returnsNotImplemented() {
    FlutterOpenimSdkPlugin plugin = new FlutterOpenimSdkPlugin();

    MethodCall call = new MethodCall("initSDK", null);
    MethodChannel.Result mockResult = mock(MethodChannel.Result.class);
    plugin.onMethodCall(call, mockResult);

    verify(mockResult).notImplemented();
  }
}
