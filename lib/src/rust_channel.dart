import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:ui' as ui;

import 'package:flutter/foundation.dart';
import 'package:flutter/services.dart';
import 'package:flutter_rust_bridge/flutter_rust_bridge_for_generated.dart' show Int64List;
import 'package:flutter_openim_sdk_rust/src/enum/conversation_type.dart';
import 'package:flutter_openim_sdk_rust/src/enum/message_type.dart';
import 'package:flutter_openim_sdk_rust/src/rust/rust_api.dart' as rust;
import 'package:flutter_openim_sdk_rust/src/rust/frb_generated.dart';

/// Bridges `flutter_openim_sdk`'s [MethodChannel] calls directly to
/// `openim-sdk-rust` (`openim_ffi`) via `flutter_rust_bridge`.
class RustOpenimChannel extends MethodChannel {
  RustOpenimChannel() : super('flutter_openim_sdk');

  Future<dynamic> Function(MethodCall call)? _handler;
  StreamSubscription<rust.FfiEvent>? _eventSub;
  bool _frbInitialized = false;
  String _apiAddr = '';
  String _wsAddr = '';
  String _dataDir = '';
  int _platformId = 1;
  String _currentUserId = '';
  final Map<String, ({String nickname, String faceUrl})> _userProfileCache = {};

  Future<void> _ensureSenderProfiles(Iterable<String> userIds) async {
    final missing = userIds
        .where((id) => id.isNotEmpty && !_userProfileCache.containsKey(id))
        .toSet()
        .toList();
    if (missing.isEmpty) return;
    try {
      final users = await rust
          .getUsersInfo(userIds: missing)
          .timeout(const Duration(seconds: 2));
      for (final u in users) {
        _userProfileCache[u.userId] = (
          nickname: u.nickname,
          faceUrl: u.faceUrl,
        );
      }
    } catch (e) {
      debugPrint('[RustChannel] _ensureSenderProfiles failed: $e');
    }
  }

  @override
  void setMethodCallHandler(Future<dynamic> Function(MethodCall call)? handler) {
    _handler = handler;
  }

  Future<void> _ensureFrbInit() async {
    if (_frbInitialized) return;
    try {
      await RustLib.init();
    } on StateError catch (e) {
      if (!e.message.contains('twice')) rethrow;
    }
    _frbInitialized = true;
  }

  Future<void> _emitConversationChanged(
    Future<dynamic> Function(MethodCall call) h,
    String conversationId,
  ) async {
    try {
      final list = await rust.getMultipleConversation(
        conversationIds: [conversationId],
      );
      if (list.isNotEmpty) {
        final convMaps = await _convListToMaps(list);
        h(MethodCall('conversationListener', {
          'type': 'onConversationChanged',
          'data': jsonEncode(convMaps),
        }));
      }
      final totalUnread = await rust.getTotalUnreadMsgCount();
      h(MethodCall('conversationListener', {
        'type': 'onTotalUnreadMessageCountChanged',
        'data': totalUnread,
      }));
    } catch (_) {}
  }

  Future<void> _emitTotalUnreadChangedIfReady() async {
    final h = _handler;
    if (h == null) return;
    try {
      final totalUnread = await rust.getTotalUnreadMsgCount();
      h(MethodCall('conversationListener', {
        'type': 'onTotalUnreadMessageCountChanged',
        'data': totalUnread,
      }));
    } catch (_) {}
  }

  static Future<int> _resolveSeq(
    String conversationId,
    String clientMsgId,
    int seq,
  ) async {
    if (seq > 0 || clientMsgId.isEmpty) return seq;
    final found = await rust.findMessageList(
      conversationId: conversationId,
      clientMsgIds: [clientMsgId],
    );
    return found.isNotEmpty ? found.first.seq : 0;
  }

  static String _resolveConversationIdFromMsg(Map<String, dynamic> msg) {
    final convId = (msg['conversationID'] ?? '').toString();
    if (convId.isNotEmpty) return convId;
    final gid = (msg['groupID'] ?? '').toString();
    if (gid.isNotEmpty) return 'sg_$gid';
    final s = (msg['sendID'] ?? '').toString();
    final r = (msg['recvID'] ?? '').toString();
    if (s.isNotEmpty && r.isNotEmpty) {
      return s.compareTo(r) <= 0 ? 'si_${s}_$r' : 'si_${r}_$s';
    }
    return '';
  }

  Future<void> _emitConversationChangedIfReady(String conversationId) async {
    final h = _handler;
    if (h == null || conversationId.isEmpty || conversationId.startsWith('n_')) {
      return;
    }
    await _emitConversationChanged(h, conversationId);
  }

  bool _hasConnectedOnce = false;

  void _startEventListener() {
    _eventSub?.cancel();
    _hasConnectedOnce = false;
    _eventSub = rust.listenEvents().listen((event) {
      final h = _handler;
      if (h == null) return;
      event.when(
        connected: () {
          h(const MethodCall('connectListener', {'type': 'onConnectSuccess'}));
          if (_hasConnectedOnce) {
            unawaited(() async {
              try {
                await rust.syncMessages();
              } catch (e) {
                debugPrint('[RustChannel] reconnect syncMessages failed: $e');
              }
              try {
                await rust.syncConversations();
              } catch (e) {
                debugPrint('[RustChannel] reconnect syncConversations failed: $e');
              }
            }());
          } else {
            _hasConnectedOnce = true;
          }
        },
        disconnected: (reason) {
          h(MethodCall('connectListener', {
            'type': 'onConnectFailed',
            'errCode': -1,
            'errMsg': reason,
          }));
        },
        kickedOffline: () {
          h(const MethodCall('connectListener', {'type': 'onKickedOffline'}));
        },
        userTokenExpired: () {
          h(const MethodCall('connectListener', {'type': 'onUserTokenExpired'}));
        },
        newMessage: (msg) async {
          if (msg.contentType == MessageType.typing) {
            var isTyping = false;
            try {
              final decoded = jsonDecode(msg.content);
              if (decoded is Map) {
                isTyping = decoded['msgTips'] == 'typing';
              }
            } catch (_) {}
            h(MethodCall('conversationListener', {
              'type': 'onConversationUserInputStatusChanged',
              'data': jsonEncode({
                'userID': msg.sendId,
                'conversationID': msg.conversationId,
                'platformIDs': isTyping ? const [1] : const <int>[],
              }),
            }));
            h(MethodCall('advancedMsgListener', {
              'type': 'onRecvOnlineOnlyMessage',
              'data': {'message': jsonEncode(_msgToMap(msg))},
            }));
            return;
          }
          await _ensureSenderProfiles([msg.sendId]);
          final eventType =
              msg.seq == 0 ? 'onRecvOnlineOnlyMessage' : 'onRecvNewMessage';
          h(MethodCall('advancedMsgListener', {
            'type': eventType,
            'data': {'message': jsonEncode(_msgToMap(msg))},
          }));
          if (msg.seq > 0 && !msg.conversationId.startsWith('n_')) {
            await _emitConversationChanged(h, msg.conversationId);
          }
        },
        msgRevoked: (conversationId, seq) async {
          Map<String, dynamic> revokedPayload = {
            'conversationID': conversationId,
            'seq': seq,
            'revokeTime': DateTime.now().millisecondsSinceEpoch,
          };
          try {
            final res = await rust.getAdvancedHistoryMessageList(
              conversationId: conversationId,
              startSeq: seq + 1,
              count: 5,
            );
            for (final m in res.messageList) {
              if (m.seq == seq) {
                await _ensureSenderProfiles([m.sendId]);
                final mapped = _msgToMap(m);
                var revokerId = m.sendId;
                try {
                  final decoded = jsonDecode(m.content);
                  if (decoded is Map) {
                    final r = (decoded['revokerID'] ??
                            decoded['revokerUserID'] ??
                            '')
                        .toString();
                    if (r.isNotEmpty) revokerId = r;
                  }
                } catch (_) {}
                revokedPayload = {
                  'revokerID': revokerId,
                  'revokerRole': 0,
                  'revokerNickname': mapped['senderNickname'],
                  'clientMsgID': m.clientMsgId,
                  'revokeTime': DateTime.now().millisecondsSinceEpoch,
                  'sourceMessageSendTime': m.sendTime,
                  'sourceMessageSendID': m.sendId,
                  'sourceMessageSenderNickname': mapped['senderNickname'],
                  'sessionType': mapped['sessionType'],
                };
                break;
              }
            }
          } catch (_) {}
          h(MethodCall('advancedMsgListener', {
            'type': 'onNewRecvMessageRevoked',
            'data': {
              'messageRevoked': jsonEncode(revokedPayload),
            },
          }));
          if (!conversationId.startsWith('n_')) {
            await _emitConversationChanged(h, conversationId);
          }
        },
        friendChanged: (contentType, detail) {
          if (contentType == 1201 ||
              contentType == 1203 ||
              contentType == 1204 ||
              contentType == 1206 ||
              contentType == 1209 ||
              contentType == 1210) {
            _userProfileCache.clear();
          }
          h(MethodCall('friendListener', {
            'type': _mapFriendEvent(contentType),
            'data': detail,
          }));
        },
        groupChanged: (contentType, detail) {
          h(MethodCall('groupListener', {
            'type': _mapGroupEvent(contentType),
            'data': detail,
          }));
        },
        notification: (contentType, detail) async {
          if (contentType == MessageType.conversationChangeNotification) {
            try {
              final map = jsonDecode(detail);
              if (map is Map) {
                final cid = (map['conversationID'] ?? '').toString();
                if (cid.isNotEmpty && !cid.startsWith('n_')) {
                  await _emitConversationChanged(h, cid);
                  return;
                }
              }
            } catch (_) {}
          }
          if (contentType == MessageType.hasReadReceiptNotification ||
              contentType == MessageType.signalHasReadReceiptNotification) {
            try {
              final map = jsonDecode(detail);
              if (map is Map) {
                final userId = (map['markAsReadUserID'] ?? '').toString();
                final cid = (map['conversationID'] ?? '').toString();
                final msgIds = (map['msgIDList'] is List)
                    ? (map['msgIDList'] as List)
                        .map((e) => e.toString())
                        .where((s) => s.isNotEmpty)
                        .toList()
                    : <String>[];
                final hasReadSeq = (map['hasReadSeq'] as num?)?.toInt() ?? 0;
                if (msgIds.isEmpty &&
                    userId.isNotEmpty &&
                    cid.startsWith('si_') &&
                    hasReadSeq > 0) {
                  try {
                    final res = await rust.getAdvancedHistoryMessageList(
                      conversationId: cid,
                      startSeq: hasReadSeq + 1,
                      count: 50,
                    );
                    for (final m in res.messageList) {
                      if (m.seq <= hasReadSeq && m.clientMsgId.isNotEmpty) {
                        msgIds.add(m.clientMsgId);
                      }
                    }
                  } catch (_) {}
                }
                if (userId.isNotEmpty && msgIds.isNotEmpty) {
                  h(MethodCall('advancedMsgListener', {
                    'type': 'onRecvC2CReadReceipt',
                    'data': {
                      'msgReceiptList': jsonEncode([
                        {
                          'userID': userId,
                          'msgIDList': msgIds,
                          'readTime': DateTime.now().millisecondsSinceEpoch,
                          'conversationID': cid,
                          'sessionType': 1,
                        }
                      ]),
                    },
                  }));
                }
              }
            } catch (_) {}
            return;
          }
          // onSyncServerFinish expects bool?; do not pass raw String detail.
          if (contentType == 0) {
            h(const MethodCall('conversationListener', {
              'type': 'onSyncServerFinish',
              'data': false,
            }));
            final totalUnread = await rust.getTotalUnreadMsgCount();
            h(MethodCall('conversationListener', {
              'type': 'onTotalUnreadMessageCountChanged',
              'data': totalUnread,
            }));
          } else if (contentType == 1 && detail.isNotEmpty) {
            await _emitConversationChanged(h, detail);
          } else if (contentType == 1300 || contentType == 1703) {
            try {
              final obj = jsonDecode(detail);
              if (obj is Map) {
                final cids = <String>[
                  if (obj['conversationID'] != null &&
                      obj['conversationID'].toString().isNotEmpty)
                    obj['conversationID'].toString(),
                  ..._stringList(obj['conversationIDList']),
                ].toSet();
                for (final cid in cids) {
                  await _emitConversationChanged(h, cid);
                }
              }
            } catch (_) {}
          }
        },
        userOnlineStatusChanged: (userId, platformIds) {
          h(MethodCall('userListener', {
            'type': 'onUserStatusChanged',
            'data': jsonEncode({
              'userID': userId,
              'status': platformIds.isNotEmpty ? 1 : 0,
              'platformIDs': platformIds,
            }),
          }));
        },
        uploadProgress: (clientMsgId, progress) {
          h(MethodCall('msgSendProgressListener', {
            'type': 'onProgress',
            'data': {
              'clientMsgID': clientMsgId,
              'progress': progress,
            },
          }));
        },
        streamMsg: (conversationId, clientMsgId, startIndex, packets, end) {
          h(MethodCall('advancedMsgListener', {
            'type': 'onRecvMessageExtensionsChanged',
            'data': jsonEncode({
              'conversationID': conversationId,
              'clientMsgID': clientMsgId,
              'startIndex': startIndex,
              'packets': packets,
              'end': end,
            }),
          }));
        },
      );
    }, onError: (Object e, StackTrace st) {
      debugPrint('[RustChannel] listenEvents error: $e\n$st');
    }, onDone: () {
      debugPrint('[RustChannel] listenEvents stream closed');
    });
  }

  static String _mapFriendEvent(int contentType) {
    switch (contentType) {
      case 1201:
        return 'onFriendApplicationAccepted';
      case 1202:
        return 'onFriendApplicationRejected';
      case 1203:
        return 'onFriendApplicationAdded';
      case 1204:
        return 'onFriendAdded';
      case 1205:
        return 'onFriendDeleted';
      case 1206:
        return 'onFriendInfoChanged';
      case 1207:
        return 'onBlackAdded';
      case 1208:
        return 'onBlackDeleted';
      default:
        return 'onFriendInfoChanged';
    }
  }

  static String _mapGroupEvent(int contentType) {
    switch (contentType) {
      case 1501:
        return 'onJoinedGroupAdded';
      case 1502:
      case 1514:
      case 1515:
      case 1519:
      case 1520:
        return 'onGroupInfoChanged';
      case 1503:
        return 'onGroupApplicationAdded';
      case 1504:
      case 1508:
        return 'onGroupMemberDeleted';
      case 1505:
        return 'onGroupApplicationAccepted';
      case 1506:
        return 'onGroupApplicationRejected';
      case 1507:
      case 1512:
      case 1513:
      case 1516:
      case 1517:
      case 1518:
        return 'onGroupMemberInfoChanged';
      case 1509:
      case 1510:
        return 'onGroupMemberAdded';
      case 1511:
        return 'onGroupDismissed';
      default:
        return 'onGroupInfoChanged';
    }
  }

  @override
  Future<T?> invokeMethod<T>(String method, [dynamic arguments]) async {
    try {
      await _ensureFrbInit();
      final args = (arguments is Map)
          ? Map<String, dynamic>.from(arguments)
          : <String, dynamic>{};

      switch (method) {
      // ===== Listener registrations (handled via listenEvents stream) =====
      case 'setConversationListener':
      case 'setFriendListener':
      case 'setGroupListener':
      case 'setAdvancedMsgListener':
      case 'setUserListener':
      case 'setListenerForService':
      case 'setCustomBusinessListener':
        return null;

      // ===== IMManager lifecycle =====
      case 'initSDK':
        _apiAddr = (args['apiAddr'] ?? '').toString();
        _wsAddr = (args['wsAddr'] ?? '').toString();
        _dataDir = (args['dataDir'] ?? '').toString();
        _platformId = (args['platformID'] as num?)?.toInt() ?? 1;
        debugPrint('[RustChannel] initSDK api=$_apiAddr ws=$_wsAddr dir=$_dataDir platform=$_platformId');
        await rust.initSdk(
          apiAddr: _apiAddr,
          wsAddr: _wsAddr,
          dataDir: _dataDir,
          platformId: _platformId,
        );
        return true as T;

      case 'unInitSDK':
        await _eventSub?.cancel();
        _eventSub = null;
        await rust.unInitSdk();
        return null;

      case 'login':
        final userId = (args['userID'] ?? '').toString();
        _currentUserId = userId;
        _userProfileCache.clear();
        final token = (args['token'] ?? '').toString();
        final safeUserId = userId
            .replaceAll(RegExp(r'[^A-Za-z0-9._-]'), '_')
            .replaceAll('..', '_');
        final dbPath = _dataDir.isEmpty
            ? 'openim_$safeUserId.db'
            : '$_dataDir/openim_$safeUserId.db';
        debugPrint('[RustChannel] login user=$userId db=$dbPath api=$_apiAddr ws=$_wsAddr');
        await rust.loginWithToken(
          apiAddr: _apiAddr,
          wsAddr: _wsAddr,
          userId: userId,
          token: token,
          platformId: _platformId,
          dbPath: dbPath,
        );
        _startEventListener();
        final selfInfo = await rust.getSelfUserInfo();
        debugPrint('[RustChannel] login ok self=${selfInfo.userId}');
        return jsonEncode(_userToMap(selfInfo)) as T;

      case 'logout':
        _currentUserId = '';
        _userProfileCache.clear();
        final sub = _eventSub;
        _eventSub = null;
        await rust.logout();
        if (sub != null) {
          unawaited(sub.cancel());
        }
        return null;

      case 'setAppBackgroundStatus':
        await rust.setAppBackgroundStatus(
          isBackground: args['isBackground'] == true,
        );
        return null;

      case 'networkStatusChanged':
        await rust.networkStatusChanged();
        return null;

      case 'getLoginStatus':
        final status = await rust.getLoginStatus();
        if (status == 3) {
          if (_currentUserId.isEmpty) {
            try {
              final self = await rust.getSelfUserInfo();
              _currentUserId = self.userId;
            } catch (_) {}
          }
          if (_eventSub == null) {
            _startEventListener();
          }
        }
        return status as T;

      case 'updateFcmToken':
        await rust.updateFcmToken(
          fcmToken: (args['fcmToken'] ?? '').toString(),
          expireTime: (args['expireTime'] as num?)?.toInt() ?? 0,
        );
        return null;

      case 'setAppBadge':
      case 'uploadLogs':
      case 'logs':
        return null;

      case 'uploadFile':
        final id = (args['id'] ?? '').toString();
        final filePath = (args['filePath'] ?? '').toString();
        final rawName = (args['name'] ?? '').toString();
        final fileName = rawName.isEmpty ? null : rawName.split('/').last;
        final url = await rust.uploadFile(
          filePath: filePath,
          fileName: fileName,
        );
        _handler?.call(MethodCall('uploadFileListener', {
          'type': 'complete',
          'data': {'id': id, 'size': 0, 'url': url, 'type': 0},
        }));
        return jsonEncode({'url': url}) as T;

      // ===== UserManager =====
      case 'getSelfUserInfo':
        final self = await rust.getSelfUserInfo();
        if (self.userId.isNotEmpty) {
          _currentUserId = self.userId;
        }
        return jsonEncode(_userToMap(self)) as T;

      case 'getUsersInfo':
        final ids = _stringList(args['userIDList']);
        final list = await rust.getUsersInfo(userIds: ids);
        return jsonEncode(list.map(_userToMap).toList()) as T;

      case 'setSelfInfo':
        await rust.setSelfInfo(
          nickname: args['nickname']?.toString(),
          faceUrl: args['faceURL']?.toString(),
          ex: args['ex']?.toString(),
          globalRecvMsgOpt: (args['globalRecvMsgOpt'] as num?)?.toInt(),
        );
        return null;

      case 'subscribeUsersStatus':
        final ids = _stringList(args['userIDs']);
        await rust.subscribeUsersStatus(userIds: ids);
        final statuses = await rust.getUserStatus(userIds: ids);
        return jsonEncode(statuses.map(_userStatusToMap).toList()) as T;

      case 'unsubscribeUsersStatus':
        await rust.unsubscribeUsersStatus(
          userIds: _stringList(args['userIDs']),
        );
        return null;

      case 'getSubscribeUsersStatus':
        final statuses = await rust.getSubscribeUsersStatus();
        return jsonEncode(statuses.map(_userStatusToMap).toList()) as T;

      case 'getUserStatus':
        final statuses = await rust.getUserStatus(
          userIds: _stringList(args['userIDs']),
        );
        return jsonEncode(statuses.map(_userStatusToMap).toList()) as T;

      // ===== ConversationManager =====
      case 'getAllConversationList':
        final list = await rust.listConversations();
        return jsonEncode(await _convListToMaps(list)) as T;

      case 'getConversationListSplit':
        final list = await rust.getConversationListSplit(
          offset: (args['offset'] as num?)?.toInt() ?? 0,
          count: (args['count'] as num?)?.toInt() ?? 20,
        );
        return jsonEncode(await _convListToMaps(list)) as T;

      case 'getOneConversation':
        final conv = await rust.getOneConversation(
          sessionType: (args['sessionType'] as num?)?.toInt() ?? 1,
          sourceId: (args['sourceID'] ?? '').toString(),
        );
        final convMaps = await _convListToMaps([conv]);
        return jsonEncode(convMaps.first) as T;

      case 'getMultipleConversation':
        final list = await rust.getMultipleConversation(
          conversationIds: _stringList(args['conversationIDList']),
        );
        return jsonEncode(await _convListToMaps(list)) as T;

      case 'setConversationDraft':
        final draftCid = (args['conversationID'] ?? '').toString();
        await rust.setConversationDraft(
          conversationId: draftCid,
          draftText: (args['draftText'] ?? '').toString(),
        );
        await _emitConversationChangedIfReady(draftCid);
        return null;

      case 'hideConversation':
        await rust.hideConversation(
          conversationId: (args['conversationID'] ?? '').toString(),
        );
        await _emitTotalUnreadChangedIfReady();
        return null;

      case 'hideAllConversations':
      case 'deleteAllConversationFromLocal':
        await rust.deleteAllConversationFromLocal();
        await _emitTotalUnreadChangedIfReady();
        return null;

      case 'getConversationIDBySessionType':
        final cid = await rust.getConversationIdBySessionType(
          sourceId: (args['sourceID'] ?? '').toString(),
          sessionType: (args['sessionType'] as num?)?.toInt() ?? 1,
        );
        return cid as T;

      case 'getTotalUnreadMsgCount':
        final cnt = await rust.getTotalUnreadMsgCount();
        return cnt.toString() as T;

      case 'getConversationRecvMessageOpt':
        final opts = await rust.getConversationRecvMessageOpt(
          conversationIds: _stringList(args['conversationIDList']),
        );
        return jsonEncode(opts
            .map((o) => {
                  'conversationID': o.conversationId,
                  'result': o.recvMsgOpt,
                })
            .toList()) as T;

      case 'deleteConversationAndDeleteAllMsg':
        await rust.deleteConversation(
          conversationId: (args['conversationID'] ?? '').toString(),
        );
        await _emitTotalUnreadChangedIfReady();
        return null;

      case 'clearConversationAndDeleteAllMsg':
        final clearCid = (args['conversationID'] ?? '').toString();
        await rust.clearConversationMessages(
          conversationId: clearCid,
        );
        await _emitConversationChangedIfReady(clearCid);
        return null;

      case 'getAtAllTag':
        return 'AtAllTag' as T;

      case 'markConversationMessageAsRead':
        final readCid = (args['conversationID'] ?? '').toString();
        await rust.markConversationRead(
          conversationId: readCid,
        );
        await _emitConversationChangedIfReady(readCid);
        return null;

      case 'searchConversations':
        final list = await rust.searchConversations(
          keyword: (args['name'] ?? '').toString(),
        );
        return jsonEncode(await _convListToMaps(list)) as T;

      case 'changeInputStates':
        final cid = (args['conversationID'] ?? '').toString();
        String? targetUid;
        if (cid.startsWith('si_')) {
          final parts = cid.substring(3).split('_');
          if (parts.length == 2) {
            targetUid = parts[0] == _currentUserId ? parts[1] : parts[0];
          }
        }
        if (targetUid != null && targetUid.isNotEmpty) {
          try {
            await rust.sendTyping(
              recvId: targetUid,
              msgTips: (args['focus'] == true) ? 'typing' : '',
            );
          } catch (_) {}
        }
        return null;

      case 'getInputStates':
        return jsonEncode(<int>[]) as T;

      case 'setConversation':
        final cid = (args['conversationID'] ?? '').toString();
        final req = (args['req'] is Map)
            ? Map<String, dynamic>.from(args['req'] as Map)
            : args;
        final convType = (req['conversationType'] as num?)?.toInt() ??
            (cid.startsWith('sg_')
                ? ConversationType.superGroup
                : ConversationType.single);
        var updated = false;
        if (req['isPinned'] != null) {
          await rust.setConversationPinned(
            conversationId: cid,
            conversationType: convType,
            isPinned: req['isPinned'] == true,
          );
          updated = true;
        }
        if (req['recvMsgOpt'] != null) {
          await rust.setConversationRecvMsgOpt(
            conversationId: cid,
            conversationType: convType,
            recvMsgOpt: (req['recvMsgOpt'] as num).toInt(),
          );
          updated = true;
        }
        if (req['isPrivateChat'] != null || req['burnDuration'] != null) {
          var nextPrivate = req['isPrivateChat'] as bool?;
          var nextBurn = (req['burnDuration'] as num?)?.toInt();
          if (nextPrivate == null || nextBurn == null) {
            final existing = await rust.getMultipleConversation(
              conversationIds: [cid],
            );
            final current = existing.isNotEmpty ? existing.first : null;
            nextPrivate ??= current?.isPrivateChat ?? false;
            nextBurn ??= (current != null && current.burnDuration > 0)
                ? current.burnDuration
                : 30;
          }
          await rust.setConversationPrivateChat(
            conversationId: cid,
            conversationType: convType,
            isPrivate: nextPrivate,
            burnDuration: nextBurn,
          );
          updated = true;
        }
        if (req['groupAtType'] != null) {
          await rust.resetConversationGroupAtType(conversationId: cid);
          updated = true;
        }
        if (updated) {
          await _emitConversationChangedIfReady(cid);
        }
        return null;

      // ===== FriendshipManager =====
      case 'getFriendsInfo':
        final list = await rust.getDesignatedFriendsInfo(
          userIds: _stringList(args['userIDList']),
        );
        return jsonEncode(list.map(_friendToMap).toList()) as T;

      case 'addFriend':
        await rust.addFriend(
          toUserId: (args['toUserID'] ?? '').toString(),
          reqMsg: (args['reqMsg'] ?? '').toString(),
        );
        return null;

      case 'getFriendApplicationListAsRecipient':
        final list = await rust.getRecvFriendApplicationList();
        return jsonEncode(list.map(_friendAppToMap).toList()) as T;

      case 'getFriendApplicationListAsApplicant':
        final list = await rust.getSelfFriendApplicationList();
        return jsonEncode(list.map(_friendAppToMap).toList()) as T;

      case 'getFriendList':
        final list = await rust.getFriendList();
        return jsonEncode(list.map(_friendToMap).toList()) as T;

      case 'getFriendListPage':
        final list = await rust.getFriendListPage(
          offset: (args['offset'] as num?)?.toInt() ?? 0,
          count: (args['count'] as num?)?.toInt() ?? 20,
        );
        return jsonEncode(list.map(_friendToMap).toList()) as T;

      case 'addBlacklist':
        await rust.addBlack(
          blackUserId: (args['userID'] ?? '').toString(),
          ex: (args['ex'] ?? '').toString(),
        );
        return null;

      case 'getBlacklist':
        final list = await rust.getBlackList();
        return jsonEncode(list.map(_blackToMap).toList()) as T;

      case 'removeBlacklist':
        await rust.removeBlack(
          blackUserId: (args['userID'] ?? '').toString(),
        );
        return null;

      case 'checkFriend':
        final reqIds = _stringList(args['userIDList']);
        final friendIds = await rust.checkFriend(userIds: reqIds);
        return jsonEncode(reqIds
            .map((id) => {'userID': id, 'result': friendIds.contains(id) ? 1 : 0})
            .toList()) as T;

      case 'deleteFriend':
        await rust.deleteFriend(
          friendUserId: (args['userID'] ?? '').toString(),
        );
        return null;

      case 'acceptFriendApplication':
        await rust.acceptFriendApplication(
          fromUserId: (args['toUserID'] ?? '').toString(),
          handleMsg: (args['handleMsg'] ?? '').toString(),
        );
        return null;

      case 'refuseFriendApplication':
        await rust.refuseFriendApplication(
          fromUserId: (args['toUserID'] ?? '').toString(),
          handleMsg: (args['handleMsg'] ?? '').toString(),
        );
        return null;

      case 'searchFriends':
        final searchParam = args['searchParam'];
        final keywordList = searchParam is Map ? searchParam['keywordList'] : null;
        final list = await rust.searchFriends(
          keyword: (keywordList is List && keywordList.isNotEmpty)
              ? keywordList.first.toString()
              : '',
        );
        return jsonEncode(list.map(_friendToMap).toList()) as T;

      case 'updateFriends':
        final req = (args['req'] is Map)
            ? Map<String, dynamic>.from(args['req'] as Map)
            : args;
        final ids = _stringList(req['friendUserIDs']);
        if (req['remark'] != null) {
          for (final id in ids) {
            await rust.setFriendRemark(
              friendUserId: id,
              remark: req['remark'].toString(),
            );
          }
        }
        if (req['isPinned'] != null) {
          await rust.setFriendsPin(
            friendUserIds: ids,
            isPinned: req['isPinned'] == true,
          );
        }
        return null;

      case 'getFriendApplicationUnhandledCount':
        final apps = await rust.getRecvFriendApplicationList();
        return apps.where((a) => a.handleResult == 0).length as T;

      // ===== GroupManager =====
      case 'inviteUserToGroup':
        await rust.inviteUserToGroup(
          groupId: (args['groupID'] ?? '').toString(),
          reason: (args['reason'] ?? '').toString(),
          userIds: _stringList(args['userIDList']),
        );
        return null;

      case 'kickGroupMember':
        await rust.kickGroupMember(
          groupId: (args['groupID'] ?? '').toString(),
          reason: (args['reason'] ?? '').toString(),
          userIds: _stringList(args['userIDList']),
        );
        return null;

      case 'getGroupMembersInfo':
        final list = await rust.getGroupMembersInfo(
          groupId: (args['groupID'] ?? '').toString(),
          userIds: _stringList(args['userIDList']),
        );
        return jsonEncode(list.map(_groupMemberToMap).toList()) as T;

      case 'getGroupMemberList':
        final rawCount = (args['count'] as num?)?.toInt() ?? 20;
        final count = rawCount > 0 ? rawCount : 20;
        final rawOffset = (args['offset'] as num?)?.toInt() ?? 0;
        final offset = rawOffset > 0 ? rawOffset : 0;
        final list = await rust.getGroupMemberList(
          groupId: (args['groupID'] ?? '').toString(),
          filter: (args['filter'] as num?)?.toInt() ?? 0,
          pageNumber: (offset ~/ count) + 1,
          showNumber: count,
        );
        return jsonEncode(list.map(_groupMemberToMap).toList()) as T;

      case 'getJoinedGroupList':
        final list = await rust.getJoinedGroups();
        return jsonEncode(list.map(_groupToMap).toList()) as T;

      case 'getJoinedGroupListPage':
        final list = await rust.getJoinedGroupListPage(
          offset: (args['offset'] as num?)?.toInt() ?? 0,
          count: (args['count'] as num?)?.toInt() ?? 20,
        );
        return jsonEncode(list.map(_groupToMap).toList()) as T;

      case 'isJoinGroup':
        final joined = await rust.isJoinedGroup(
          groupId: (args['groupID'] ?? '').toString(),
        );
        return joined.toString() as T;

      case 'createGroup':
        final gInfo = (args['groupInfo'] is Map)
            ? Map<String, dynamic>.from(args['groupInfo'] as Map)
            : <String, dynamic>{};
        final g = await rust.createGroup(
          groupName: (gInfo['groupName'] ?? '').toString(),
          faceUrl: (gInfo['faceURL'] ?? '').toString(),
          introduction: (gInfo['introduction'] ?? '').toString(),
          notification: (gInfo['notification'] ?? '').toString(),
          memberUserIds: _stringList(args['memberUserIDs']),
        );
        return jsonEncode(_groupToMap(g)) as T;

      case 'setGroupInfo':
        final gInfo = (args['groupInfo'] is Map)
            ? Map<String, dynamic>.from(args['groupInfo'] as Map)
            : args;
        await rust.setGroupInfo(
          groupId: (gInfo['groupID'] ?? '').toString(),
          groupName: gInfo['groupName']?.toString(),
          faceUrl: gInfo['faceURL']?.toString(),
          notification: gInfo['notification']?.toString(),
          introduction: gInfo['introduction']?.toString(),
        );
        return null;

      case 'getGroupsInfo':
        final list = await rust.getGroupsInfo(
          groupIds: _stringList(args['groupIDList']),
        );
        return jsonEncode(list.map(_groupToMap).toList()) as T;

      case 'joinGroup':
        await rust.joinGroup(
          groupId: (args['groupID'] ?? '').toString(),
          reqMsg: (args['reason'] ?? '').toString(),
          joinSource: (args['joinSource'] as num?)?.toInt() ?? 3,
        );
        return null;

      case 'quitGroup':
        await rust.quitGroup(groupId: (args['groupID'] ?? '').toString());
        return null;

      case 'transferGroupOwner':
        await rust.transferGroupOwner(
          groupId: (args['groupID'] ?? '').toString(),
          newOwnerUserId: (args['userID'] ?? '').toString(),
        );
        return null;

      case 'getGroupApplicationListAsRecipient':
        final list = await rust.getRecvGroupApplicationList();
        return jsonEncode(list.map(_groupAppToMap).toList()) as T;

      case 'getGroupApplicationListAsApplicant':
        final list = await rust.getSelfGroupApplicationList();
        return jsonEncode(list.map(_groupAppToMap).toList()) as T;

      case 'acceptGroupApplication':
        await rust.acceptGroupApplication(
          groupId: (args['groupID'] ?? '').toString(),
          fromUserId: (args['userID'] ?? '').toString(),
          handleMsg: (args['handleMsg'] ?? '').toString(),
        );
        return null;

      case 'refuseGroupApplication':
        await rust.refuseGroupApplication(
          groupId: (args['groupID'] ?? '').toString(),
          fromUserId: (args['userID'] ?? '').toString(),
          handleMsg: (args['handleMsg'] ?? '').toString(),
        );
        return null;

      case 'dismissGroup':
        await rust.dismissGroup(groupId: (args['groupID'] ?? '').toString());
        return null;

      case 'changeGroupMute':
        await rust.muteGroup(
          groupId: (args['groupID'] ?? '').toString(),
          mute: args['mute'] == true,
        );
        return null;

      case 'changeGroupMemberMute':
        await rust.muteGroupMember(
          groupId: (args['groupID'] ?? '').toString(),
          userId: (args['userID'] ?? '').toString(),
          mutedSeconds: (args['seconds'] as num?)?.toInt() ?? 0,
        );
        return null;

      case 'searchGroups':
        final searchParam = (args['searchParam'] is Map)
            ? Map<String, dynamic>.from(args['searchParam'] as Map)
            : args;
        final kwList = searchParam['keywordList'];
        final list = await rust.searchGroups(
          keyword: (kwList is List && kwList.isNotEmpty)
              ? kwList.first.toString()
              : '',
        );
        return jsonEncode(list.map(_groupToMap).toList()) as T;

      case 'getGroupMemberListByJoinTimeFilter':
        final list = await rust.getGroupMemberListByJoinTime(
          groupId: (args['groupID'] ?? '').toString(),
          joinTimeBegin: (args['joinTimeBegin'] as num?)?.toInt() ?? 0,
          joinTimeEnd: (args['joinTimeEnd'] as num?)?.toInt() ?? 0,
          offset: (args['offset'] as num?)?.toInt() ?? 0,
          count: (args['count'] as num?)?.toInt() ?? 20,
        );
        return jsonEncode(list.map(_groupMemberToMap).toList()) as T;

      case 'getGroupMemberOwnerAndAdmin':
        final list = await rust.getGroupOwnerAndAdmin(
          groupId: (args['groupID'] ?? '').toString(),
        );
        return jsonEncode(list.map(_groupMemberToMap).toList()) as T;

      case 'searchGroupMembers':
        final searchParam = (args['searchParam'] is Map)
            ? Map<String, dynamic>.from(args['searchParam'] as Map)
            : args;
        final kwList = searchParam['keywordList'];
        final list = await rust.searchGroupMembers(
          groupId: (searchParam['groupID'] ?? '').toString(),
          keyword: (kwList is List && kwList.isNotEmpty)
              ? kwList.first.toString()
              : '',
          offset: (searchParam['offset'] as num?)?.toInt() ?? 0,
          count: (searchParam['count'] as num?)?.toInt() ?? 20,
        );
        return jsonEncode(list.map(_groupMemberToMap).toList()) as T;

      case 'setGroupMemberInfo':
        final info = (args['info'] is Map)
            ? Map<String, dynamic>.from(args['info'] as Map)
            : args;
        final gid = (info['groupID'] ?? '').toString();
        final uid = (info['userID'] ?? '').toString();
        if (info['nickname'] != null) {
          await rust.setGroupMemberNickname(
            groupId: gid,
            userId: uid,
            nickname: info['nickname'].toString(),
          );
        }
        if (info['roleLevel'] != null) {
          await rust.setGroupMemberRole(
            groupId: gid,
            userId: uid,
            roleLevel: (info['roleLevel'] as num).toInt(),
          );
        }
        return null;

      case 'getUsersInGroup':
        final ids = await rust.getUsersInGroup(
          groupId: (args['groupID'] ?? '').toString(),
          userIds: _stringList(args['userIDs']),
        );
        return jsonEncode(ids) as T;

      case 'getGroupApplicationUnhandledCount':
        final cnt = await rust.getGroupApplicationUnhandledCount(
          time: (args['time'] as num?)?.toInt() ?? 0,
        );
        return cnt as T;

      // ===== MessageManager =====
      case 'createTextMessage':
        final draft = await rust.createTextMessage(
          text: (args['text'] ?? '').toString(),
        );
        return jsonEncode(_draftToMap(draft)) as T;

      case 'createAdvancedTextMessage':
        final draft = await rust.createTextMessage(
          text: (args['text'] ?? '').toString(),
        );
        return jsonEncode(_draftToMap(draft)) as T;

      case 'createTextAtMessage':
        final text = (args['text'] ?? '').toString();
        final atIds = _stringList(args['atUserIDList']);
        final atUsersInfo = (args['atUserInfoList'] is List)
            ? List<Map<String, dynamic>>.from(
                (args['atUserInfoList'] as List)
                    .whereType<Map>()
                    .map((e) => Map<String, dynamic>.from(e)),
              )
            : <Map<String, dynamic>>[];
        final elemJson = jsonEncode({
          'text': text,
          'atUserList': atIds,
          if (atUsersInfo.isNotEmpty) 'atUsersInfo': atUsersInfo,
        });
        return jsonEncode(_draftEnvelope('at', 106, {
          'atTextElem': {
            'text': text,
            'atUserList': atIds,
            if (atUsersInfo.isNotEmpty) 'atUsersInfo': atUsersInfo,
          },
          'ex': elemJson,
        })) as T;

      case 'createImageMessage':
      case 'createImageMessageFromFullPath':
        final path = (args['imagePath'] ?? '').toString();
        final (w, h) = await _readImageSize(path);
        return jsonEncode(_draftEnvelope('img', 102, {
          'pictureElem': {
            'sourcePath': path,
            'sourcePicture': {'width': w, 'height': h},
            'bigPicture': {'width': w, 'height': h},
            'snapshotPicture': {'width': w, 'height': h},
          },
        })) as T;

      case 'createSoundMessage':
      case 'createSoundMessageFromFullPath':
        final path = (args['soundPath'] ?? '').toString();
        final dur = (args['duration'] as num?)?.toInt() ?? 0;
        return jsonEncode(_draftEnvelope('snd', 103, {
          'soundElem': {'soundPath': path, 'duration': dur},
        })) as T;

      case 'createVideoMessage':
      case 'createVideoMessageFromFullPath':
        return jsonEncode(_draftEnvelope('vid', 104, {
          'videoElem': {
            'videoPath': (args['videoPath'] ?? '').toString(),
            'duration': (args['duration'] as num?)?.toInt() ?? 0,
            'snapshotPath': (args['snapshotPath'] ?? '').toString(),
          },
        })) as T;

      case 'createFileMessage':
      case 'createFileMessageFromFullPath':
        final filePath = (args['filePath'] ?? '').toString();
        var fileSize = 0;
        if (filePath.isNotEmpty) {
          try {
            final f = File(filePath);
            if (await f.exists()) {
              fileSize = await f.length();
            }
          } catch (_) {}
        }
        return jsonEncode(_draftEnvelope('file', 105, {
          'fileElem': {
            'filePath': filePath,
            'fileName': (args['fileName'] ?? '').toString(),
            'fileSize': fileSize,
          },
        })) as T;

      case 'createFaceMessage':
        final draft = await rust.createFaceMessage(
          index: (args['index'] as num?)?.toInt() ?? 0,
          data: (args['data'] ?? '').toString(),
        );
        return jsonEncode(_draftToMap(draft)) as T;

      case 'createLocationMessage':
        final draft = await rust.createLocationMessage(
          description: (args['description'] ?? '').toString(),
          longitude: (args['longitude'] as num?)?.toDouble() ?? 0.0,
          latitude: (args['latitude'] as num?)?.toDouble() ?? 0.0,
        );
        return jsonEncode(_draftToMap(draft)) as T;

      case 'createCustomMessage':
        final draft = await rust.createCustomMessage(
          data: (args['data'] ?? '').toString(),
          description: (args['description'] ?? '').toString(),
          extension_: (args['extension'] ?? '').toString(),
        );
        return jsonEncode(_draftToMap(draft)) as T;

      case 'createCardMessage':
        final card = Map<String, dynamic>.from(
          (args['cardMessage'] as Map?) ?? const {},
        );
        final draft = await rust.createCardMessage(
          userId: (card['userID'] ?? '').toString(),
          nickname: (card['nickname'] ?? '').toString(),
          faceUrl: (card['faceURL'] ?? '').toString(),
          ex: (card['ex'] ?? '').toString(),
        );
        return jsonEncode(_draftToMap(draft)) as T;

      case 'createQuoteMessage':
      case 'createAdvancedQuoteMessage':
        final quoted = (args['quoteMessage'] is Map)
            ? Map<String, dynamic>.from(args['quoteMessage'] as Map)
            : <String, dynamic>{};
        final convId = _resolveConversationIdFromMsg(quoted);
        final quotedSeq = await _resolveSeq(
          convId,
          (quoted['clientMsgID'] ?? '').toString(),
          (quoted['seq'] as num?)?.toInt() ?? 0,
        );
        final draft = await rust.createQuoteMessage(
          conversationId: convId,
          quotedSeq: quotedSeq,
          text: (args['quoteText'] ?? args['text'] ?? '').toString(),
        );
        return jsonEncode(_draftToMap(draft)) as T;

      case 'createForwardMessage':
        final msg = (args['message'] is Map)
            ? Map<String, dynamic>.from(args['message'] as Map)
            : <String, dynamic>{};
        final convId = _resolveConversationIdFromMsg(msg);
        final msgSeq = await _resolveSeq(
          convId,
          (msg['clientMsgID'] ?? '').toString(),
          (msg['seq'] as num?)?.toInt() ?? 0,
        );
        final draft = await rust.createForwardMessage(
          conversationId: convId,
          seq: msgSeq,
        );
        return jsonEncode(_draftToMap(draft)) as T;

      case 'createMergerMessage':
        final msgs = (args['messageList'] is List)
            ? (args['messageList'] as List)
                .whereType<Map>()
                .map((m) => Map<String, dynamic>.from(m))
                .toList()
            : <Map<String, dynamic>>[];
        final seqs = msgs
            .map((m) => (m['seq'] as num?)?.toInt() ?? 0)
            .where((s) => s > 0)
            .toList();
        return jsonEncode(_draftEnvelope('merge', 107, {
          'mergeElem': {
            'title': (args['title'] ?? '').toString(),
            'abstractList': _stringList(args['summaryList']),
            'multiMessage': msgs,
          },
          'ex': jsonEncode({'seqs': seqs, 'title': (args['title'] ?? '').toString()}),
        })) as T;

      case 'createImageMessageByURL':
        final source = (args['sourcePicture'] is Map)
            ? Map<String, dynamic>.from(args['sourcePicture'] as Map)
            : <String, dynamic>{};
        final draft = await rust.createImageMessageByUrl(
          url: (source['url'] ?? '').toString(),
          size: (source['size'] as num?)?.toInt() ?? 0,
          mime: (source['type'] ?? 'image/jpeg').toString(),
        );
        return jsonEncode(_draftToMap(draft)) as T;

      case 'createSoundMessageByURL':
        final info = (args['soundElem'] is Map)
            ? Map<String, dynamic>.from(args['soundElem'] as Map)
            : args;
        final draft = await rust.createSoundMessageByUrl(
          url: (info['sourceUrl'] ?? '').toString(),
          size: (info['dataSize'] as num?)?.toInt() ?? 0,
          duration: (info['duration'] as num?)?.toInt() ?? 0,
          soundType: (info['soundType'] ?? 'aac').toString(),
        );
        return jsonEncode(_draftToMap(draft)) as T;

      case 'createVideoMessageByURL':
        final info = (args['videoElem'] is Map)
            ? Map<String, dynamic>.from(args['videoElem'] as Map)
            : args;
        final draft = await rust.createVideoMessageByUrl(
          videoUrl: (info['videoUrl'] ?? '').toString(),
          videoSize: (info['videoSize'] as num?)?.toInt() ?? 0,
          duration: (info['duration'] as num?)?.toInt() ?? 0,
          videoType: (info['videoType'] ?? 'mp4').toString(),
          snapshotUrl: (info['snapshotUrl'] ?? '').toString(),
        );
        return jsonEncode(_draftToMap(draft)) as T;

      case 'createFileMessageByURL':
        final info = (args['fileElem'] is Map)
            ? Map<String, dynamic>.from(args['fileElem'] as Map)
            : args;
        final draft = await rust.createFileMessageByUrl(
          url: (info['sourceUrl'] ?? '').toString(),
          fileName: (info['fileName'] ?? '').toString(),
          fileSize: (info['fileSize'] as num?)?.toInt() ?? 0,
          fileType: (info['fileType'] ?? '').toString(),
        );
        return jsonEncode(_draftToMap(draft)) as T;

      case 'sendMessage':
      case 'sendMessageNotOss':
        final msg = Map<String, dynamic>.from(args['message'] as Map);
        final recvId = (args['userID'] ?? '').toString();
        final groupId = (args['groupID'] ?? '').toString();
        final ct = (msg['contentType'] as num?)?.toInt() ?? MessageType.text;
        final sendClientMsgId = (msg['clientMsgID'] ?? '').toString();
        void emitSendProgress(int progress) {
          if (sendClientMsgId.isEmpty) return;
          _handler?.call(MethodCall('msgSendProgressListener', {
            'type': 'onProgress',
            'data': {
              'clientMsgID': sendClientMsgId,
              'progress': progress,
            },
          }));
        }

        // Upload local media via uploadFile and send through rust.sendMessage
        // so the original draft clientMsgID is preserved end-to-end.
        // Skip re-upload when a remote URL is already present (e.g. forwarded
        // messages) and clear stale local paths so they are not leaked.
        if (ct == MessageType.picture && msg['pictureElem'] is Map) {
          final elem = Map<String, dynamic>.from(msg['pictureElem'] as Map);
          final src = Map<String, dynamic>.from(
              (elem['sourcePicture'] as Map?) ?? const {});
          final big = Map<String, dynamic>.from(
              (elem['bigPicture'] as Map?) ?? const {});
          final snap = Map<String, dynamic>.from(
              (elem['snapshotPicture'] as Map?) ?? const {});
          final existingUrl = [src['url'], big['url'], snap['url']]
              .map((v) => (v ?? '').toString().trim())
              .firstWhere((v) => v.isNotEmpty, orElse: () => '');
          final p = (elem['sourcePath'] ?? '').toString();
          if (existingUrl.isNotEmpty) {
            elem['sourcePath'] = '';
            msg['pictureElem'] = elem;
          } else if (p.isNotEmpty) {
            final url = sendClientMsgId.isNotEmpty
                ? await rust.uploadFileWithProgress(
                    filePath: p,
                    clientMsgId: sendClientMsgId,
                  )
                : await rust.uploadFile(filePath: p);
            final size = await File(p).length();
            final w = (src['width'] as num?)?.toInt() ?? 0;
            final h = (src['height'] as num?)?.toInt() ?? 0;
            final (rw, rh) = (w > 0 && h > 0) ? (w, h) : await _readImageSize(p);
            final picInfo = {
              'uuid': (src['uuid'] ?? '').toString(),
              'type': (src['type'] ?? 'image/jpeg').toString(),
              'size': size,
              'width': rw,
              'height': rh,
              'url': url,
            };
            elem['sourcePicture'] = picInfo;
            elem['bigPicture'] = picInfo;
            elem['snapshotPicture'] = picInfo;
            msg['pictureElem'] = elem;
          }
        } else if (ct == MessageType.voice && msg['soundElem'] is Map) {
          final elem = Map<String, dynamic>.from(msg['soundElem'] as Map);
          final existingUrl = (elem['sourceUrl'] ?? '').toString().trim();
          final p = (elem['soundPath'] ?? '').toString();
          if (existingUrl.isNotEmpty) {
            elem['soundPath'] = '';
            msg['soundElem'] = elem;
          } else if (p.isNotEmpty) {
            final url = sendClientMsgId.isNotEmpty
                ? await rust.uploadFileWithProgress(
                    filePath: p,
                    clientMsgId: sendClientMsgId,
                  )
                : await rust.uploadFile(filePath: p);
            final size = await File(p).length();
            elem['sourceUrl'] = url;
            elem['dataSize'] = size;
            msg['soundElem'] = elem;
          }
        } else if (ct == MessageType.video && msg['videoElem'] is Map) {
          final elem = Map<String, dynamic>.from(msg['videoElem'] as Map);
          final existingVideoUrl = (elem['videoUrl'] ?? '').toString().trim();
          final existingSnapUrl = (elem['snapshotUrl'] ?? '').toString().trim();
          final p = (elem['videoPath'] ?? '').toString();
          if (existingVideoUrl.isNotEmpty) {
            elem['videoPath'] = '';
            if (existingSnapUrl.isNotEmpty) {
              elem['snapshotPath'] = '';
            }
            msg['videoElem'] = elem;
          } else if (p.isNotEmpty) {
            final videoUrl = sendClientMsgId.isNotEmpty
                ? await rust.uploadFileWithProgress(
                    filePath: p,
                    clientMsgId: sendClientMsgId,
                  )
                : await rust.uploadFile(filePath: p);
            final size = await File(p).length();
            final snap = (elem['snapshotPath'] ?? '').toString();
            if (existingSnapUrl.isEmpty && snap.isNotEmpty) {
              elem['snapshotUrl'] = await rust.uploadFile(filePath: snap);
              final (sw, sh) = await _readImageSize(snap);
              if (sw > 0) elem['snapshotWidth'] = sw;
              if (sh > 0) elem['snapshotHeight'] = sh;
            }
            elem['videoUrl'] = videoUrl;
            elem['videoSize'] = size;
            msg['videoElem'] = elem;
          }
        } else if (ct == MessageType.file && msg['fileElem'] is Map) {
          final elem = Map<String, dynamic>.from(msg['fileElem'] as Map);
          final existingUrl = (elem['sourceUrl'] ?? '').toString().trim();
          final p = (elem['filePath'] ?? '').toString();
          if (existingUrl.isNotEmpty) {
            elem['filePath'] = '';
            msg['fileElem'] = elem;
          } else if (p.isNotEmpty) {
            final name = (elem['fileName'] ?? '').toString();
            final url = sendClientMsgId.isNotEmpty
                ? await rust.uploadFileWithProgress(
                    filePath: p,
                    fileName: name.isEmpty ? null : name,
                    clientMsgId: sendClientMsgId,
                  )
                : await rust.uploadFile(
                    filePath: p,
                    fileName: name.isEmpty ? null : name,
                  );
            final size = await File(p).length();
            elem['sourceUrl'] = url;
            elem['fileSize'] = size;
            msg['fileElem'] = elem;
          }
        }

        final offline = (args['offlinePushInfo'] is Map)
            ? Map<String, dynamic>.from(args['offlinePushInfo'] as Map)
            : null;
        final isOnlineOnly = args['isOnlineOnly'] == true;
        final sent = await rust.sendMessage(
          draft: _mapToDraft(msg),
          recvId: recvId,
          groupId: groupId,
          offlinePush: offline == null
              ? null
              : rust.FfiOfflinePushInfo(
                  title: (offline['title'] ?? '').toString(),
                  desc: (offline['desc'] ?? '').toString(),
                  ex: (offline['ex'] ?? '').toString(),
                  iosPushSound: (offline['iOSPushSound'] ?? '').toString(),
                  iosBadgeCount: offline['iOSBadgeCount'] == true,
                  signalInfo: (offline['signalInfo'] ?? '').toString(),
                ),
          isOnlineOnly: isOnlineOnly,
        );
        emitSendProgress(100);
        if (!isOnlineOnly) {
          await _emitConversationChangedIfReady(sent.conversationId);
        }
        await _ensureSenderProfiles([sent.sendId]);
        return jsonEncode(_msgToMap(sent)) as T;

      case 'insertSingleMessageToLocalStorage':
        final msg = Map<String, dynamic>.from(args['message'] as Map);
        final saved = await rust.insertSingleMessageToLocalStorage(
          recvId: (args['receiverID'] ?? '').toString(),
          sendId: (args['senderID'] ?? '').toString(),
          draft: _mapToDraft(msg),
        );
        await _ensureSenderProfiles([saved.sendId]);
        await _emitConversationChangedIfReady(saved.conversationId);
        return jsonEncode(_msgToMap(saved)) as T;

      case 'insertGroupMessageToLocalStorage':
        final msg = Map<String, dynamic>.from(args['message'] as Map);
        final saved = await rust.insertGroupMessageToLocalStorage(
          groupId: (args['groupID'] ?? '').toString(),
          sendId: (args['senderID'] ?? '').toString(),
          draft: _mapToDraft(msg),
        );
        await _ensureSenderProfiles([saved.sendId]);
        await _emitConversationChangedIfReady(saved.conversationId);
        return jsonEncode(_msgToMap(saved)) as T;

      case 'deleteMessageFromLocalStorage':
      case 'deleteMessageFromLocalAndSvr':
      case 'deleteMessagesFromLocalStorage':
      case 'deleteMessagesFromLocalAndSvr':
        final delCid = (args['conversationID'] ?? '').toString();
        final isBatch = method.startsWith('deleteMessages');
        final rawIds = isBatch
            ? _stringList(args['clientMsgIDs'])
            : [
                if ((args['clientMsgID'] ?? '').toString().isNotEmpty)
                  (args['clientMsgID'] ?? '').toString(),
              ];
        final rawSeqs = isBatch
            ? ((args['seqs'] is List)
                ? (args['seqs'] as List)
                    .whereType<num>()
                    .map((n) => n.toInt())
                    .where((s) => s != 0)
                    .toSet()
                : <int>{})
            : <int>{
                if (((args['seq'] as num?)?.toInt() ?? 0) != 0)
                  (args['seq'] as num).toInt(),
              };

        final resolvedSeqs = <int>{...rawSeqs};
        final clientMsgIds = rawIds.where((id) => id.isNotEmpty).toSet().toList();
        if (clientMsgIds.isNotEmpty && (!isBatch || rawSeqs.length < clientMsgIds.length)) {
          final found = await rust.findMessageList(
            conversationId: delCid,
            clientMsgIds: clientMsgIds,
          );
          for (final m in found) {
            if (m.seq != 0) resolvedSeqs.add(m.seq);
          }
        }

        if (resolvedSeqs.isNotEmpty || clientMsgIds.isNotEmpty) {
          await rust.deleteMessages(
            conversationId: delCid,
            seqs: Int64List.fromList(resolvedSeqs.toList()),
            clientMsgIds: clientMsgIds,
          );
          await _emitConversationChangedIfReady(delCid);
        } else {
          debugPrint(
            '[RustChannel] deleteMessages skipped: seqs and clientMsgIDs empty cid=$delCid',
          );
        }
        return null;

      case 'deleteAllMsgFromLocal':
      case 'deleteAllMsgFromLocalAndSvr':
        final clearCid = (args['conversationID'] ?? '').toString();
        await rust.clearConversationMessages(conversationId: clearCid);
        await _emitConversationChangedIfReady(clearCid);
        return null;

      case 'revokeMessage':
        final revokeCid = (args['conversationID'] ?? '').toString();
        final revokeSeq = await _resolveSeq(
          revokeCid,
          (args['clientMsgID'] ?? '').toString(),
          (args['seq'] as num?)?.toInt() ?? 0,
        );
        await rust.revokeMessage(
          conversationId: revokeCid,
          seq: revokeSeq,
        );
        await _emitConversationChangedIfReady(revokeCid);
        return null;

      case 'markMessagesAsReadByMsgID':
        final seqs = (args['clientMsgIDList'] is List) ? <int>[] : <int>[];
        await rust.markMessagesRead(
          conversationId: (args['conversationID'] ?? '').toString(),
          hasReadSeq: 0,
          seqs: Int64List.fromList(seqs),
        );
        return null;

      case 'getAdvancedHistoryMessageList':
        final cid = (args['conversationID'] ?? '').toString();
        var startSeq = (args['startSeq'] as num?)?.toInt() ?? 0;
        final startId = (args['startClientMsgID'] ?? '').toString();
        if (startSeq == 0 && startId.isNotEmpty) {
          final found = await rust.findMessageList(
            conversationId: cid,
            clientMsgIds: [startId],
          );
          if (found.isNotEmpty) {
            startSeq = found.first.seq;
          }
        }
        final res = await rust.getAdvancedHistoryMessageList(
          conversationId: cid,
          startSeq: startSeq,
          count: (args['count'] as num?)?.toInt() ?? 20,
        );
        final filtered = res.messageList.reversed
            .where((m) => m.contentType != 113)
            .toList();
        await _ensureSenderProfiles(filtered.map((m) => m.sendId));
        return jsonEncode({
          'messageList': filtered.map(_msgToMap).toList(),
          'lastMinSeq': res.lastMinSeq,
          'isEnd': res.isEnd,
          'errCode': 0,
          'errMsg': '',
        }) as T;

      case 'getAdvancedHistoryMessageListReverse':
        final cidRev = (args['conversationID'] ?? '').toString();
        var startSeqRev = (args['startSeq'] as num?)?.toInt() ?? 0;
        final startIdRev = (args['startClientMsgID'] ?? '').toString();
        if (startSeqRev == 0 && startIdRev.isNotEmpty) {
          final found = await rust.findMessageList(
            conversationId: cidRev,
            clientMsgIds: [startIdRev],
          );
          if (found.isNotEmpty) {
            startSeqRev = found.first.seq;
          }
        }
        final res = await rust.getAdvancedHistoryMessageListReverse(
          conversationId: cidRev,
          startSeq: startSeqRev,
          count: (args['count'] as num?)?.toInt() ?? 20,
        );
        final filteredRev =
            res.messageList.where((m) => m.contentType != 113).toList();
        await _ensureSenderProfiles(filteredRev.map((m) => m.sendId));
        return jsonEncode({
          'messageList': filteredRev.map(_msgToMap).toList(),
          'lastMinSeq': res.lastMinSeq,
          'isEnd': res.isEnd,
          'errCode': 0,
          'errMsg': '',
        }) as T;

      case 'searchLocalMessages':
        final filter = (args['filter'] is Map)
            ? Map<String, dynamic>.from(args['filter'] as Map)
            : args;
        final rawPage = (filter['pageIndex'] as num?)?.toInt() ?? 1;
        final pageIndex = rawPage > 0 ? rawPage : 1;
        final rawCount = (filter['count'] as num?)?.toInt() ?? 20;
        final count = rawCount > 0 ? rawCount : 20;
        final list = await rust.searchLocalMessagesAdvanced(
          conversationId: filter['conversationID']?.toString(),
          keywords: _stringList(filter['keywordList']),
          contentTypes: (filter['messageTypeList'] is List)
              ? (filter['messageTypeList'] as List)
                  .whereType<num>()
                  .map((e) => e.toInt())
                  .toList()
              : <int>[],
          startTime: (filter['searchTimePosition'] as num?)?.toInt() ?? 0,
          endTime: (filter['searchTimePeriod'] as num?)?.toInt() ?? 0,
          offset: (pageIndex - 1) * count,
          count: count,
        );
        await _ensureSenderProfiles(list.map((m) => m.sendId));
        final grouped = <String, List<rust.FfiMessage>>{};
        for (final m in list) {
          grouped.putIfAbsent(m.conversationId, () => <rust.FfiMessage>[]).add(m);
        }
        final convMetaById = <String, Map<String, dynamic>>{};
        if (grouped.isNotEmpty) {
          final convs = await rust.getMultipleConversation(
            conversationIds: grouped.keys.toList(),
          );
          for (final c in await _convListToMaps(convs)) {
            final cid = (c['conversationID'] ?? '').toString();
            if (cid.isNotEmpty) {
              convMetaById[cid] = c;
            }
          }
        }
        final items = grouped.entries.map((entry) {
          final meta = convMetaById[entry.key];
          return {
            'conversationID': entry.key,
            'conversationType': meta?['conversationType'],
            'showName': meta?['showName'],
            'faceURL': meta?['faceURL'],
            'messageCount': entry.value.length,
            'messageList': entry.value.map(_msgToMap).toList(),
          };
        }).toList();
        return jsonEncode({
          'totalCount': list.length,
          'searchResultItems': items,
        }) as T;

      case 'findMessageList':
        final list = await rust.findMessageList(
          conversationId: (args['conversationID'] ?? '').toString(),
          clientMsgIds: _stringList(args['clientMsgIDList']),
        );
        await _ensureSenderProfiles(list.map((m) => m.sendId));
        return jsonEncode({
          'totalCount': list.length,
          'findResultItems': [
            {
              'conversationID': (args['conversationID'] ?? '').toString(),
              'messageCount': list.length,
              'messageList': list.map(_msgToMap).toList(),
            }
          ],
        }) as T;

      case 'setMessageLocalEx':
        final exCid = (args['conversationID'] ?? '').toString();
        final exClientId = (args['clientMsgID'] ?? '').toString();
        final exSeq = await _resolveSeq(
          exCid,
          exClientId,
          (args['seq'] as num?)?.toInt() ?? 0,
        );
        if (exSeq != 0) {
          await rust.setMessageLocalEx(
            conversationId: exCid,
            seq: exSeq,
            localEx: (args['localEx'] ?? '').toString(),
          );
        } else {
          debugPrint(
            '[RustChannel] setMessageLocalEx skipped: seq not found cid=$exCid clientMsgID=$exClientId',
          );
        }
        return null;

      default:
        throw MissingPluginException('RustOpenimChannel: unimplemented method $method');
    }
    } catch (e, s) {
      debugPrint('[RustChannel] invokeMethod($method) error: $e\n$s');
      final match =
          RegExp(r'code=(-?\d+),\s*msg=([^\r\n]+)').firstMatch(e.toString());
      if (match != null) {
        var msg = match.group(2)!.trim();
        // Strip only an unmatched trailing ')' from AnyhowException(...).
        if (msg.endsWith(')') &&
            '('.allMatches(msg).length < ')'.allMatches(msg).length) {
          msg = msg.substring(0, msg.length - 1).trim();
        }
        throw PlatformException(
          code: match.group(1)!,
          message: msg,
          details: e.toString(),
        );
      }
      rethrow;
    }
  }

  static List<String> _stringList(dynamic val) {
    if (val is List) return val.map((e) => e.toString()).toList();
    return const [];
  }

  static rust.FfiDraftMessage _mapToDraft(Map<String, dynamic> m) {
    final ct = (m['contentType'] as num?)?.toInt() ?? 101;
    String content = (m['content'] ?? '').toString();
    if (content.isEmpty) {
      if (m['textElem'] is Map) {
        content = jsonEncode(m['textElem']);
      } else if (m['faceElem'] is Map) {
        content = jsonEncode(m['faceElem']);
      } else if (m['locationElem'] is Map) {
        content = jsonEncode(m['locationElem']);
      } else if (m['customElem'] is Map) {
        content = jsonEncode(m['customElem']);
      } else if (m['cardElem'] is Map) {
        content = jsonEncode(m['cardElem']);
      } else if (m['atTextElem'] is Map) {
        content = jsonEncode(m['atTextElem']);
      } else if (m['mergeElem'] is Map) {
        content = jsonEncode(m['mergeElem']);
      } else if (m['quoteElem'] is Map) {
        content = jsonEncode(m['quoteElem']);
      } else if (m['pictureElem'] is Map) {
        content = jsonEncode(m['pictureElem']);
      } else if (m['soundElem'] is Map) {
        content = jsonEncode(m['soundElem']);
      } else if (m['videoElem'] is Map) {
        content = jsonEncode(m['videoElem']);
      } else if (m['fileElem'] is Map) {
        content = jsonEncode(m['fileElem']);
      }
    }
    final exRaw = (m['ex'] ?? '').toString();
    if (exRaw.isNotEmpty && content.isNotEmpty) {
      try {
        final exDecoded = jsonDecode(exRaw);
        final contentDecoded = jsonDecode(content);
        if (exDecoded is Map &&
            exDecoded['forwardFrom'] != null &&
            contentDecoded is Map) {
          contentDecoded['forwardFrom'] = exDecoded['forwardFrom'];
          content = jsonEncode(contentDecoded);
        }
      } catch (_) {}
    }
    return rust.FfiDraftMessage(
      clientMsgId: (m['clientMsgID'] ?? '').toString(),
      contentType: ct,
      content: content,
      sendTime: (m['sendTime'] as num?)?.toInt() ??
          DateTime.now().millisecondsSinceEpoch,
    );
  }

  Map<String, dynamic> _draftEnvelope(
    String prefix,
    int contentType,
    Map<String, dynamic> extra,
  ) {
    final now = DateTime.now().millisecondsSinceEpoch;
    return {
      'clientMsgID': '${prefix}_${DateTime.now().microsecondsSinceEpoch}',
      'contentType': contentType,
      'sendID': _currentUserId,
      'sendTime': now,
      'createTime': now,
      'status': 1,
      'isRead': false,
      'isReact': false,
      'isExternalExtensions': false,
      ...extra,
    };
  }

  Map<String, dynamic> _draftToMap(rust.FfiDraftMessage d) {
    Map<String, dynamic>? decoded;
    try {
      final obj = jsonDecode(d.content);
      if (obj is Map<String, dynamic>) decoded = obj;
    } catch (_) {}
    return {
      'clientMsgID': d.clientMsgId,
      'contentType': d.contentType,
      'content': d.content,
      'sendID': _currentUserId,
      'sendTime': d.sendTime,
      'createTime': d.sendTime,
      'status': 1,
      'isRead': false,
      'isReact': false,
      'isExternalExtensions': false,
      ..._elemPayload(d.contentType, d.content, decoded),
    };
  }

  static String _extractText(String raw) {
    try {
      final decoded = jsonDecode(raw);
      if (decoded is Map && decoded['content'] != null) {
        return decoded['content'].toString();
      }
    } catch (_) {}
    return raw;
  }

  Map<String, dynamic> _msgToMap(rust.FfiMessage m) {
    Map<String, dynamic>? decoded;
    try {
      final obj = jsonDecode(m.content);
      if (obj is Map<String, dynamic>) decoded = obj;
    } catch (_) {}

    final isSingle = m.conversationId.startsWith('si_');
    String recvId = '';
    String groupId = '';
    if (isSingle) {
      final parts = m.conversationId.substring(3).split('_');
      if (parts.length == 2) {
        recvId = parts[0] == m.sendId ? parts[1] : parts[0];
      }
    } else if (m.conversationId.contains('_')) {
      final idx = m.conversationId.indexOf('_');
      groupId = m.conversationId.substring(idx + 1);
    }

    var isRead = false;
    if (m.localEx.isNotEmpty) {
      try {
        final exObj = jsonDecode(m.localEx);
        if (exObj is Map && exObj['isRead'] == true) {
          isRead = true;
        }
      } catch (_) {}
    }

    final profile = _userProfileCache[m.sendId];
    return {
      'clientMsgID': m.clientMsgId,
      'serverMsgID': m.serverMsgId,
      'sendID': m.sendId,
      'recvID': recvId,
      'groupID': groupId,
      'sessionType':
          isSingle ? ConversationType.single : ConversationType.superGroup,
      'senderNickname': profile?.nickname ?? '',
      'senderFaceUrl': profile?.faceUrl ?? '',
      'contentType': m.contentType,
      'seq': m.seq,
      'sendTime': m.sendTime,
      'createTime': m.sendTime,
      'status': m.status,
      'isRead': isRead,
      if (m.localEx.isNotEmpty) 'localEx': m.localEx,
      if (decoded != null && decoded['forwardFrom'] != null)
        'ex': jsonEncode({'forwardFrom': decoded['forwardFrom']}),
      'isReact': false,
      'isExternalExtensions': false,
      'localEx': m.localEx,
      'content': m.content,
      ..._elemPayload(m.contentType, m.content, decoded),
    };
  }

  static Map<String, dynamic> _elemPayload(
    int contentType,
    String raw,
    Map<String, dynamic>? decoded,
  ) {
    switch (contentType) {
      case MessageType.text:
        return {
          'textElem': {'content': _extractText(raw)},
        };
      case MessageType.picture:
        if (decoded != null) {
          final pic = Map<String, dynamic>.from(decoded);
          for (final k in const ['sourcePicture', 'bigPicture', 'snapshotPicture']) {
            if (pic[k] is Map) {
              final info = Map<String, dynamic>.from(pic[k] as Map);
              final w = (info['width'] as num?)?.toInt() ?? 0;
              final h = (info['height'] as num?)?.toInt() ?? 0;
              if (w <= 0) info['width'] = 200;
              if (h <= 0) info['height'] = 200;
              pic[k] = info;
            }
          }
          return {'pictureElem': pic};
        }
        break;
      case MessageType.voice:
        if (decoded != null) return {'soundElem': decoded};
        break;
      case MessageType.video:
        if (decoded != null) {
          final vid = Map<String, dynamic>.from(decoded);
          if (((vid['snapshotWidth'] as num?)?.toInt() ?? 0) <= 0) {
            vid['snapshotWidth'] = 200;
          }
          if (((vid['snapshotHeight'] as num?)?.toInt() ?? 0) <= 0) {
            vid['snapshotHeight'] = 200;
          }
          return {'videoElem': vid};
        }
        break;
      case MessageType.file:
        if (decoded != null) return {'fileElem': decoded};
        break;
      case MessageType.atText:
        if (decoded != null) return {'atTextElem': decoded};
        break;
      case MessageType.merger:
        if (decoded != null) {
          final merge = Map<String, dynamic>.from(decoded);
          if (merge['multiMessage'] is List) {
            merge['multiMessage'] = (merge['multiMessage'] as List).map((item) {
              if (item is Map) {
                return {
                  'isRead': false,
                  'isReact': false,
                  'isExternalExtensions': false,
                  ...Map<String, dynamic>.from(item),
                };
              }
              return item;
            }).toList();
          }
          return {'mergeElem': merge};
        }
        break;
      case MessageType.card:
        if (decoded != null) return {'cardElem': decoded};
        break;
      case MessageType.location:
        if (decoded != null) return {'locationElem': decoded};
        break;
      case MessageType.custom:
        if (decoded != null) return {'customElem': decoded};
        break;
      case MessageType.typing:
        if (decoded != null) return {'typingElem': decoded};
        break;
      case MessageType.quote:
        if (decoded != null) {
          final quote = Map<String, dynamic>.from(decoded);
          if (quote['quoteMessage'] is Map) {
            final qm = Map<String, dynamic>.from(quote['quoteMessage'] as Map);
            qm.putIfAbsent('isRead', () => false);
            qm.putIfAbsent('isReact', () => false);
            qm.putIfAbsent('isExternalExtensions', () => false);
            quote['quoteMessage'] = qm;
          }
          return {'quoteElem': quote};
        }
        break;
      case MessageType.customFace:
        if (decoded != null) return {'faceElem': decoded};
        break;
      default:
        if (contentType >= MessageType.notificationBegin) {
          if (decoded != null && decoded.containsKey('detail')) {
            return {'notificationElem': decoded};
          }
          return {
            'notificationElem': {'detail': raw},
          };
        }
        break;
    }
    return {
      'contentType': MessageType.text,
      'textElem': {'content': _extractText(raw)},
    };
  }

  Future<List<Map<String, dynamic>>> _convListToMaps(
    List<rust.FfiConversation> list,
  ) async {
    final latestByCid = <String, rust.FfiMessage>{};
    for (final c in list) {
      if (c.latestMsg.isEmpty) continue;
      try {
        final msgs = await rust.searchLocalMessagesAdvanced(
          conversationId: c.conversationId,
          keywords: const [],
          contentTypes: const [],
          startTime: 0,
          endTime: 0,
          offset: 0,
          count: 1,
        );
        if (msgs.isNotEmpty) {
          latestByCid[c.conversationId] = msgs.first;
        }
      } catch (_) {}
    }
    if (latestByCid.isNotEmpty) {
      await _ensureSenderProfiles(latestByCid.values.map((m) => m.sendId));
    }
    return list
        .map((c) => _convToMap(c, latestMsg: latestByCid[c.conversationId]))
        .toList();
  }

  Map<String, dynamic> _convToMap(
    rust.FfiConversation c, {
    rust.FfiMessage? latestMsg,
  }) {
    Map<String, dynamic>? decoded;
    if (c.latestMsg.isNotEmpty) {
      try {
        final obj = jsonDecode(c.latestMsg);
        if (obj is Map<String, dynamic>) decoded = obj;
      } catch (_) {}
    }
    final ct = c.latestMsgContentType == 0 ? 101 : c.latestMsgContentType;
    return {
      'conversationID': c.conversationId,
      'conversationType': c.conversationType,
      'userID': c.conversationType == 1 ? c.peerId : '',
      'groupID': c.conversationType != 1 ? c.peerId : '',
      'showName': c.peerNickname.isNotEmpty ? c.peerNickname : c.peerId,
      'faceURL': c.peerFaceUrl,
      'recvMsgOpt': c.recvMsgOpt,
      'unreadCount': c.unreadCount,
      'latestMsgSendTime': c.latestMsgSendTime,
      if (latestMsg != null)
        'latestMsg': _msgToMap(latestMsg)
      else if (c.latestMsg.isNotEmpty)
        'latestMsg': {
          'contentType': ct,
          'sendTime': c.latestMsgSendTime,
          'sessionType': c.conversationType,
          'senderNickname': '',
          ..._elemPayload(ct, c.latestMsg, decoded),
        },
      'draftText': c.draftText,
      'draftTextTime': c.draftTextTime,
      'isPinned': c.isPinned,
      'isPrivateChat': c.isPrivateChat,
      'burnDuration': c.burnDuration,
      'groupAtType': c.groupAtType,
    };
  }

  static Map<String, dynamic> _userToMap(rust.FfiUserProfile u) => {
        'userID': u.userId,
        'nickname': u.nickname,
        'faceURL': u.faceUrl,
        'ex': u.ex,
        'globalRecvMsgOpt': u.globalRecvMsgOpt,
      };

  static Map<String, dynamic> _userStatusToMap(rust.FfiUserStatus s) => {
        'userID': s.userId,
        'status': s.status,
        'platformIDs': s.platformIds,
      };

  static Map<String, dynamic> _friendToMap(rust.FfiFriend f) => {
        'friendUser': {
          'userID': f.userId,
          'nickname': f.nickname,
          'faceURL': f.faceUrl,
          'remark': f.remark,
        },
        'userID': f.userId,
        'nickname': f.nickname,
        'faceURL': f.faceUrl,
        'remark': f.remark,
        'relationship': 1,
      };

  static Map<String, dynamic> _friendAppToMap(rust.FfiFriendApplication a) => {
        'fromUserID': a.fromUserId,
        'fromNickname': a.fromNickname,
        'fromFaceURL': a.fromFaceUrl,
        'toUserID': a.toUserId,
        'toNickname': a.toNickname,
        'toFaceURL': a.toFaceUrl,
        'handleResult': a.handleResult,
        'reqMsg': a.reqMsg,
        'createTime': a.createTime,
        'handleMsg': a.handleMsg,
        'handleTime': a.handleTime,
      };

  static Map<String, dynamic> _blackToMap(rust.FfiBlackInfo b) => {
        'userID': b.userId,
        'nickname': b.nickname,
        'faceURL': b.faceUrl,
        'createTime': b.createTime,
      };

  static Map<String, dynamic> _groupToMap(rust.FfiGroup g) => {
        'groupID': g.groupId,
        'groupName': g.groupName,
        'faceURL': g.faceUrl,
        'memberCount': g.memberCount,
        'ownerUserID': g.ownerUserId,
        'notification': g.notification,
        'status': g.status,
      };

  static Map<String, dynamic> _groupMemberToMap(rust.FfiGroupMember m) => {
        'groupID': m.groupId,
        'userID': m.userId,
        'nickname': m.nickname,
        'faceURL': m.faceUrl,
        'roleLevel': m.roleLevel,
        'joinTime': m.joinTime,
        'muteEndTime': m.muteEndTime,
        'joinSource': m.joinSource,
        'inviterUserID': m.inviterUserId,
      };

  static Map<String, dynamic> _groupAppToMap(rust.FfiGroupApplication a) => {
        'groupID': a.groupId,
        'groupName': a.groupName,
        'groupFaceURL': a.groupFaceUrl,
        'userID': a.userId,
        'nickname': a.nickname,
        'userFaceURL': a.userFaceUrl,
        'handleResult': a.handleResult,
        'reqMsg': a.reqMsg,
        'handleMsg': a.handleMsg,
        'reqTime': a.reqTime,
        'handleTime': a.handleTime,
      };

  static Future<(int, int)> _readImageSize(String path) async {
    if (path.isEmpty) return (200, 200);
    try {
      final buffer = await ui.ImmutableBuffer.fromFilePath(path);
      final descriptor = await ui.ImageDescriptor.encoded(buffer);
      final w = descriptor.width;
      final h = descriptor.height;
      descriptor.dispose();
      buffer.dispose();
      if (w > 0 && h > 0) return (w, h);
    } catch (_) {}
    return (200, 200);
  }
}
