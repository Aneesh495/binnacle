#!/usr/bin/env python3
"""Create and verify a deterministic source kit for native Pike delivery tests."""
import gzip
import hashlib
import io
import json
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile

ROOT = Path(__file__).resolve().parents[1]
INPUTS = [
    "LICENSE",
    "README.md",
    "docs/OFFLINE_FIFO.md",
    "docs/RETAINED_STORE.md",
    "docs/SESSION_DELIVERY.md",
    "scripts/verify-pike-delivery-package.py",
    "src/Binnacle.pmod/Admin.pmod/DashboardAssets.pmod",
    "src/Binnacle.pmod/Admin.pmod/HttpServer.pike",
    "src/Binnacle.pmod/Admin.pmod/RestApi.pike",
    "src/Binnacle.pmod/Admin.pmod/module.pmod",
    "src/Binnacle.pmod/Cluster.pmod/BridgeNode.pike",
    "src/Binnacle.pmod/Cluster.pmod/ClusterMesh.pike",
    "src/Binnacle.pmod/Cluster.pmod/PeerConnection.pike",
    "src/Binnacle.pmod/Cluster.pmod/ReplicationProtocol.pmod",
    "src/Binnacle.pmod/Cluster.pmod/module.pmod",
    "src/Binnacle.pmod/Constants.pmod",
    "src/Binnacle.pmod/Engine.pmod/AuthProvider.pike",
    "src/Binnacle.pmod/Engine.pmod/BrokerServer.pike",
    "src/Binnacle.pmod/Engine.pmod/ConnectionActor.pike",
    "src/Binnacle.pmod/Engine.pmod/InflightWindow.pike",
    "src/Binnacle.pmod/Engine.pmod/PacketIdPool.pike",
    "src/Binnacle.pmod/Engine.pmod/QoSHandler.pike",
    "src/Binnacle.pmod/Engine.pmod/RateLimiter.pike",
    "src/Binnacle.pmod/Engine.pmod/module.pmod",
    "src/Binnacle.pmod/Errors.pmod",
    "src/Binnacle.pmod/Metrics.pmod/LatencyHistogram.pike",
    "src/Binnacle.pmod/Metrics.pmod/MetricsRegistry.pike",
    "src/Binnacle.pmod/Metrics.pmod/PrometheusExporter.pmod",
    "src/Binnacle.pmod/Metrics.pmod/module.pmod",
    "src/Binnacle.pmod/Protocol.pmod/AuthPacket.pike",
    "src/Binnacle.pmod/Protocol.pmod/ConnAckPacket.pike",
    "src/Binnacle.pmod/Protocol.pmod/ConnectPacket.pike",
    "src/Binnacle.pmod/Protocol.pmod/DisconnectPacket.pike",
    "src/Binnacle.pmod/Protocol.pmod/Packet.pike",
    "src/Binnacle.pmod/Protocol.pmod/PacketHeader.pike",
    "src/Binnacle.pmod/Protocol.pmod/PacketParser.pmod",
    "src/Binnacle.pmod/Protocol.pmod/PingReqPacket.pike",
    "src/Binnacle.pmod/Protocol.pmod/PingRespPacket.pike",
    "src/Binnacle.pmod/Protocol.pmod/Properties.pmod",
    "src/Binnacle.pmod/Protocol.pmod/PubAckPacket.pike",
    "src/Binnacle.pmod/Protocol.pmod/PubCompPacket.pike",
    "src/Binnacle.pmod/Protocol.pmod/PubRecPacket.pike",
    "src/Binnacle.pmod/Protocol.pmod/PubRelPacket.pike",
    "src/Binnacle.pmod/Protocol.pmod/PublishPacket.pike",
    "src/Binnacle.pmod/Protocol.pmod/SubAckPacket.pike",
    "src/Binnacle.pmod/Protocol.pmod/SubscribePacket.pike",
    "src/Binnacle.pmod/Protocol.pmod/UnsubAckPacket.pike",
    "src/Binnacle.pmod/Protocol.pmod/UnsubscribePacket.pike",
    "src/Binnacle.pmod/Protocol.pmod/VarInt.pmod",
    "src/Binnacle.pmod/Protocol.pmod/module.pmod",
    "src/Binnacle.pmod/Router.pmod/RetainedStore.pike",
    "src/Binnacle.pmod/Router.pmod/SharedSubscriptionGroup.pike",
    "src/Binnacle.pmod/Router.pmod/Subscription.pike",
    "src/Binnacle.pmod/Router.pmod/SubscriptionTable.pike",
    "src/Binnacle.pmod/Router.pmod/SystemTopicProvider.pike",
    "src/Binnacle.pmod/Router.pmod/TopicAliasMap.pike",
    "src/Binnacle.pmod/Router.pmod/TopicTrie.pike",
    "src/Binnacle.pmod/Router.pmod/TopicTrieNode.pike",
    "src/Binnacle.pmod/Router.pmod/module.pmod",
    "src/Binnacle.pmod/Session.pmod/OfflineQueue.pike",
    "src/Binnacle.pmod/Session.pmod/Session.pike",
    "src/Binnacle.pmod/Session.pmod/SessionManager.pike",
    "src/Binnacle.pmod/Session.pmod/WillManager.pike",
    "src/Binnacle.pmod/Session.pmod/module.pmod",
    "src/Binnacle.pmod/Storage.pmod/SegmentFile.pike",
    "src/Binnacle.pmod/Storage.pmod/SnapshotManager.pike",
    "src/Binnacle.pmod/Storage.pmod/StorageEngine.pike",
    "src/Binnacle.pmod/Storage.pmod/WalReader.pike",
    "src/Binnacle.pmod/Storage.pmod/WalRecord.pmod",
    "src/Binnacle.pmod/Storage.pmod/WalWriter.pike",
    "src/Binnacle.pmod/Storage.pmod/module.pmod",
    "src/Binnacle.pmod/Stream.pmod/ActionDispatcher.pike",
    "src/Binnacle.pmod/Stream.pmod/ExpressionParser.pike",
    "src/Binnacle.pmod/Stream.pmod/JsonPath.pmod",
    "src/Binnacle.pmod/Stream.pmod/Rule.pike",
    "src/Binnacle.pmod/Stream.pmod/RulePipeline.pike",
    "src/Binnacle.pmod/Stream.pmod/WindowAggregator.pike",
    "src/Binnacle.pmod/Stream.pmod/module.pmod",
    "src/Binnacle.pmod/Transport.pmod/TcpServer.pike",
    "src/Binnacle.pmod/Transport.pmod/TlsServer.pike",
    "src/Binnacle.pmod/Transport.pmod/WebSocketFrame.pike",
    "src/Binnacle.pmod/Transport.pmod/WebSocketParser.pmod",
    "src/Binnacle.pmod/Transport.pmod/WebSocketTransport.pike",
    "src/Binnacle.pmod/Transport.pmod/module.pmod",
    "src/Binnacle.pmod/Types.pmod",
    "src/Binnacle.pmod/Utils.pmod/ConfigParser.pmod",
    "src/Binnacle.pmod/Utils.pmod/Crc32.pmod",
    "src/Binnacle.pmod/Utils.pmod/Logger.pmod",
    "src/Binnacle.pmod/Utils.pmod/StringUtil.pmod",
    "src/Binnacle.pmod/Utils.pmod/Time.pmod",
    "src/Binnacle.pmod/Utils.pmod/module.pmod",
    "src/Binnacle.pmod/module.pmod",
    "src/bin/binnacle.pike",
    "src/bin/binnacle_admin.pike",
    "src/bin/binnacle_pub.pike",
    "src/bin/binnacle_sub.pike",
    "tests/TestFramework.pmod",
    "tests/regressions/test_bug_session_expiry_cleanup.pike",
    "tests/unit/test_offline_queue.pike",
    "tests/unit/test_qos_handler.pike",
    "tests/unit/test_retained_store.pike",
    "tests/unit/test_session_lifecycle.pike"
]
TESTS = [
    "tests/unit/test_offline_queue.pike",
    "tests/unit/test_retained_store.pike",
    "tests/unit/test_qos_handler.pike",
    "tests/unit/test_session_lifecycle.pike",
    "tests/regressions/test_bug_session_expiry_cleanup.pike"
]
RECEIPT = "pike-delivery-source-manifest.json"

def package(root):
    source_paths = sorted(p.relative_to(root).as_posix()
                          for p in (root / "src").rglob("*") if p.is_file())
    assert source_paths == [p for p in INPUTS if p.startswith("src/")]
    files = {}
    for name in INPUTS:
        path = root / name
        assert path.is_file() and not path.is_symlink(), name
        files[name] = path.read_bytes()
    manifest = [{"path": name, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}
                for name, data in sorted(files.items())]
    files[RECEIPT] = (json.dumps({"format": 1, "files": manifest},
                                 sort_keys=True, separators=(",", ":")) + "\n").encode()
    out = io.BytesIO()
    with gzip.GzipFile(filename="", fileobj=out, mode="wb", mtime=0) as compressed:
        with tarfile.open(fileobj=compressed, mode="w", format=tarfile.USTAR_FORMAT) as tar:
            for name, data in sorted(files.items()):
                member = tarfile.TarInfo(name)
                member.size = len(data)
                member.mode = 0o644
                member.mtime = member.uid = member.gid = 0
                member.uname = member.gname = ""
                tar.addfile(member, io.BytesIO(data))
    return out.getvalue()

def verify(output):
    data = package(ROOT)
    assert data == package(ROOT)
    with tempfile.TemporaryDirectory(prefix="binnacle-pike-") as temporary:
        detached = Path(temporary)
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as tar:
            assert tar.getnames() == sorted(INPUTS + [RECEIPT])
            receipt = json.load(tar.extractfile(RECEIPT))
            assert receipt["format"] == 1
            assert [row["path"] for row in receipt["files"]] == INPUTS
            for row in receipt["files"]:
                member = tar.getmember(row["path"])
                assert member.isfile() and member.mode == 0o644
                assert member.mtime == member.uid == member.gid == 0
                raw = tar.extractfile(member).read()
                assert raw == (ROOT / row["path"]).read_bytes()
                assert len(raw) == row["bytes"]
                assert hashlib.sha256(raw).hexdigest() == row["sha256"]
                dest = detached / row["path"]
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(raw)
        for suite in TESTS:
            subprocess.run(["pike8.0", "-Msrc", "-Mtests", suite], cwd=detached, check=True)
        assert package(detached) == data
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_bytes(data)
    print(f"verified {len(INPUTS)} source inputs, {len(TESTS)} detached native suites")
    print(f"archive bytes={len(data)} sha256={hashlib.sha256(data).hexdigest()}")

if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: python3 scripts/verify-pike-delivery-package.py OUTPUT.tar.gz")
    verify(Path(sys.argv[1]))
