import 'package:flutter_test/flutter_test.dart';

import 'package:flutter_openim_sdk_example/main.dart';

void main() {
  testWidgets('Example app renders login button', (WidgetTester tester) async {
    await tester.pumpWidget(const MyApp());

    expect(find.text('Plugin example app'), findsOneWidget);
    expect(find.text('login'), findsOneWidget);
  });
}
