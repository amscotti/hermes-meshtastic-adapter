"""Channel-text XEdDSA signatures on real library packets.

meshtastic 2.7.11 has no ``Data.xeddsa_signature``, so ``MessageToDict`` never
puts the signature in ``packet["decoded"]``; it survives only as protobuf field
10 of ``packet["raw"].decoded``. These tests drive the real library path
(``MeshInterface._handlePacketFromRadio`` on a parsed ``MeshPacket``) rather
than hand-built dicts, so they fail if the adapter stops finding the
signature, and they pin every way the wire field can be wrong.
"""

import asyncio
import os
import sys
import tempfile
import time
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
hermes_agent_path = os.path.expanduser(os.getenv("HERMES_AGENT_PATH", "~/.hermes/hermes-agent"))
if os.path.exists(hermes_agent_path):
    sys.path.append(hermes_agent_path)

import meshtastic.mesh_interface as mesh_interface  # noqa: E402
from google.protobuf.message import DecodeError  # noqa: E402
from meshtastic.protobuf import mesh_pb2  # noqa: E402
from pubsub import pub  # noqa: E402

import inbound  # noqa: E402
import telemetry_db  # noqa: E402
from adapter import MeshtasticAdapter  # noqa: E402
from inbound import (  # noqa: E402
    _xeddsa_signing_buffer,
    channel_node_keys,
    channel_sender_verified,
    xeddsa_signature_from_wire,
)
from test_inbound import (  # noqa: E402
    _BLANK_ENV,
    _ed25519_with_curve_public,
    _unlink_db_files,
)

SENDER = "!ab12cd34"
SENDER_NUM = 0xAB12CD34
BROADCAST = 0xFFFFFFFF
TEXT_PORTNUM = 1
SIGNATURE_FIELD = 10
WIRE_VARINT, WIRE_FIXED64, WIRE_LEN, WIRE_START_GROUP, WIRE_FIXED32 = 0, 1, 2, 3, 5


def _varint(value: int) -> bytes:
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _tag(field: int, wire_type: int) -> bytes:
    return _varint((field << 3) | wire_type)


def _len_field(field: int, body: bytes) -> bytes:
    return _tag(field, WIRE_LEN) + _varint(len(body)) + body


def _signature_field(signature: bytes) -> bytes:
    return _len_field(SIGNATURE_FIELD, signature)


def _data_wire(payload: bytes, *, extra: bytes = b"", bitfield: int | None = 1) -> bytes:
    data = mesh_pb2.Data(portnum=TEXT_PORTNUM, payload=payload)
    if bitfield is not None:
        data.bitfield = bitfield
    return data.SerializeToString() + extra


def _mesh_packet(
    data_wire: bytes,
    *,
    sender_num: int = SENDER_NUM,
    to: int = BROADCAST,
    packet_id: int = 4242,
    **header,
) -> mesh_pb2.MeshPacket:
    """A MeshPacket parsed from bytes, as the library receives it off the radio."""
    head = mesh_pb2.MeshPacket(to=to, id=packet_id, **header)
    setattr(head, "from", sender_num)
    wire = head.SerializeToString() + _len_field(4, data_wire)
    packet = mesh_pb2.MeshPacket()
    packet.ParseFromString(wire)
    return packet


_IFACE = mesh_interface.MeshInterface(noProto=True)
_IFACE.nodes = {}
_IFACE.nodesByNum = {}


def _library_packet(mesh_packet: mesh_pb2.MeshPacket) -> dict:
    """The dict the real library publishes to ``meshtastic.receive`` subscribers."""
    received: list[dict] = []

    def listener(packet, interface=None):
        received.append(packet)

    pub.subscribe(listener, "meshtastic.receive")
    try:
        with patch.object(
            mesh_interface.publishingThread, "queueWork", side_effect=lambda fn: fn()
        ):
            _IFACE._handlePacketFromRadio(mesh_packet)
    finally:
        pub.unsubscribe(listener, "meshtastic.receive")
    assert len(received) == 1
    packet = received[0]
    packet["fromId"] = f"!{packet['from']:08x}"
    return packet


def _signed_packet(
    payload: bytes = b"hello channel", *, bitfield: int | None = 1, **header
) -> tuple[dict, bytes, bytes]:
    """A library packet carrying a real XEdDSA signature, its X25519 key, and the signature."""
    unsigned = _library_packet(_mesh_packet(_data_wire(payload, bitfield=bitfield), **header))
    private, curve = _ed25519_with_curve_public()
    signature = private.sign(_xeddsa_signing_buffer(unsigned, SENDER))
    extra = _signature_field(signature)
    signed = _library_packet(
        _mesh_packet(_data_wire(payload, extra=extra, bitfield=bitfield), **header)
    )
    return signed, curve, signature


def _packet_with_extra(extra: bytes, payload: bytes = b"hello channel") -> dict:
    return _library_packet(_mesh_packet(_data_wire(payload, extra=extra)))


class _FakeRaw:
    """A ``raw`` whose Data serializes to chosen bytes (what a hostile wire could not be parsed to)."""

    def __init__(self, wire):
        self.decoded = MagicMock()
        if isinstance(wire, Exception):
            self.decoded.SerializeToString.side_effect = wire
        else:
            self.decoded.SerializeToString.return_value = wire


class TestWireParser(unittest.TestCase):
    """``xeddsa_signature_from_wire`` on raw serialized ``Data`` bytes."""

    SIG = bytes(range(64))

    def test_signature_is_found_wherever_it_sits(self) -> None:
        other = (
            _tag(11, WIRE_VARINT)
            + _varint(300)
            + _tag(12, WIRE_FIXED64)
            + b"\x01" * 8
            + _tag(13, WIRE_FIXED32)
            + b"\x02" * 4
            + _len_field(14, b"abc")
        )
        sig = _signature_field(self.SIG)
        known = _data_wire(b"hi")
        for name, wire in {
            "only": sig,
            "first": sig + known,
            "last": known + sig,
            "between unknown fields": other + sig + other,
            "after other unknown": known + other + sig,
        }.items():
            with self.subTest(name):
                self.assertEqual(xeddsa_signature_from_wire(wire), self.SIG)

    def test_absent_or_empty_is_none(self) -> None:
        self.assertIsNone(xeddsa_signature_from_wire(b""))
        self.assertIsNone(xeddsa_signature_from_wire(_data_wire(b"hi")))
        self.assertIsNone(xeddsa_signature_from_wire(_len_field(11, self.SIG)))

    def test_wrong_signature_length_is_none(self) -> None:
        for length in (0, 1, 32, 63, 65, 128):
            with self.subTest(length=length):
                self.assertIsNone(xeddsa_signature_from_wire(_signature_field(b"\x07" * length)))

    def test_wrong_wire_type_is_none(self) -> None:
        for name, wire in {
            "varint": _tag(SIGNATURE_FIELD, WIRE_VARINT) + _varint(5),
            "fixed64": _tag(SIGNATURE_FIELD, WIRE_FIXED64) + self.SIG[:8],
            "fixed32": _tag(SIGNATURE_FIELD, WIRE_FIXED32) + self.SIG[:4],
            "group": _tag(SIGNATURE_FIELD, WIRE_START_GROUP) + self.SIG,
        }.items():
            with self.subTest(name):
                self.assertIsNone(xeddsa_signature_from_wire(wire))

    def test_wrong_wire_type_alongside_a_valid_one_is_none(self) -> None:
        wire = _signature_field(self.SIG) + _tag(SIGNATURE_FIELD, WIRE_VARINT) + _varint(1)
        self.assertIsNone(xeddsa_signature_from_wire(wire))

    def test_duplicate_is_none_even_when_identical(self) -> None:
        same = _signature_field(self.SIG) * 2
        different = _signature_field(self.SIG) + _signature_field(bytes(reversed(self.SIG)))
        short_then_valid = _signature_field(b"\x00" * 3) + _signature_field(self.SIG)
        for name, wire in {
            "same": same,
            "different": different,
            "short then valid": short_then_valid,
            "valid then short": _signature_field(self.SIG) + _signature_field(b"\x00" * 3),
        }.items():
            with self.subTest(name):
                self.assertIsNone(xeddsa_signature_from_wire(wire))

    def test_truncated_input_is_none(self) -> None:
        full = _data_wire(b"hi") + _signature_field(self.SIG)
        for cut in range(len(_data_wire(b"hi")) + 1, len(full)):
            with self.subTest(cut=cut):
                self.assertIsNone(xeddsa_signature_from_wire(full[:cut]))

    def test_truncated_neighbouring_fields_are_none(self) -> None:
        sig = _signature_field(self.SIG)
        for name, wire in {
            "dangling continuation tag": b"\x80",
            "dangling continuation length": _tag(SIGNATURE_FIELD, WIRE_LEN) + b"\x80",
            "length without body": _tag(SIGNATURE_FIELD, WIRE_LEN) + _varint(64),
            "short fixed64 before": _tag(12, WIRE_FIXED64) + b"\x01" * 4 + sig,
            "short fixed32 before": _tag(13, WIRE_FIXED32) + b"\x01" + sig,
            "unterminated varint before": _tag(11, WIRE_VARINT) + b"\xff\xff",
            "length-delimited overruns": _tag(14, WIRE_LEN) + _varint(200) + b"ab",
            "huge length": _tag(SIGNATURE_FIELD, WIRE_LEN) + _varint(2**60) + self.SIG,
            "huge neighbour length": _tag(14, WIRE_LEN) + _varint(2**60) + sig,
        }.items():
            with self.subTest(name):
                self.assertIsNone(xeddsa_signature_from_wire(wire))

    def test_malformed_framing_is_none(self) -> None:
        sig = _signature_field(self.SIG)
        for name, wire in {
            "field number zero": b"\x00\x01" + sig,
            "over-long varint": _tag(11, WIRE_VARINT) + b"\xff" * 10 + b"\x01" + sig,
            "end-group tag": _tag(11, 4) + sig,
            "group neighbour": _tag(11, WIRE_START_GROUP) + _tag(11, 4) + sig,
            "reserved wire type 6": _tag(11, 6) + sig,
            "reserved wire type 7": _tag(11, 7) + sig,
        }.items():
            with self.subTest(name):
                self.assertIsNone(xeddsa_signature_from_wire(wire))


class TestRealLibraryPackets(unittest.TestCase):
    """Packets produced by the real meshtastic library from parsed protobufs."""

    def test_library_drops_signature_from_decoded_dict(self) -> None:
        """The reason for the wire parse: the field is unknown to Data and to the dict."""
        packet, _, signature = _signed_packet()
        self.assertNotIn("xeddsaSignature", packet["decoded"])
        self.assertNotIn("xeddsa_signature", packet["decoded"])
        # Documents the pinned library's gap. If a bump makes Data.xeddsa_signature a
        # known field, drop this assertion: the wire parse still finds it and the
        # dict then carries a matching copy.
        self.assertNotIn(SIGNATURE_FIELD, {f.number for f in mesh_pb2.Data.DESCRIPTOR.fields})
        self.assertEqual(
            xeddsa_signature_from_wire(packet["raw"].decoded.SerializeToString()), signature
        )

    def test_valid_signature_verifies_against_configured_key(self) -> None:
        for bitfield in (None, 0, 1, 3):
            with self.subTest(bitfield=bitfield):
                packet, curve, _ = _signed_packet(bitfield=bitfield)
                self.assertTrue(channel_sender_verified(packet, SENDER, {SENDER: curve}))

    def test_valid_signature_with_env_and_extra_configured_keys(self) -> None:
        packet, curve, _ = _signed_packet()
        from_env = channel_node_keys({"MESHTASTIC_CHANNEL_NODE_KEYS": f"{SENDER}={curve.hex()}"})
        from_extra = channel_node_keys({}, {"channel_node_keys": {SENDER: curve.hex()}})
        self.assertTrue(channel_sender_verified(packet, SENDER, from_env))
        self.assertTrue(channel_sender_verified(packet, SENDER, from_extra))

    def test_unsigned_channel_text_fails(self) -> None:
        packet = _packet_with_extra(b"")
        curve = _ed25519_with_curve_public()[1]
        self.assertFalse(channel_sender_verified(packet, SENDER, {SENDER: curve}))

    def test_no_key_or_unusable_key_fails_closed(self) -> None:
        packet, curve, _ = _signed_packet()
        self.assertFalse(channel_sender_verified(packet, SENDER, {}))
        self.assertFalse(channel_sender_verified(packet, SENDER, {"!00000001": curve}))
        for name, key in {
            "31 bytes": curve[:31],
            "33 bytes": curve + b"\x00",
            "empty": b"",
            "hex text": curve.hex(),
            "none": None,
        }.items():
            with self.subTest(name):
                self.assertFalse(channel_sender_verified(packet, SENDER, {SENDER: key}))

    def test_bad_env_key_entries_are_ignored_and_fail_closed(self) -> None:
        packet, curve, _ = _signed_packet()
        for name, raw in {
            "short": f"{SENDER}={curve[:31].hex()}",
            "long": f"{SENDER}={curve.hex()}00",
            "not hex": f"{SENDER}={'zz' * 32}",
            "no equals": f"{SENDER}{curve.hex()}",
            "bad node": f"ab12={curve.hex()}",
        }.items():
            with self.subTest(name):
                keys = channel_node_keys({"MESHTASTIC_CHANNEL_NODE_KEYS": raw})
                self.assertEqual(keys, {})
                self.assertFalse(channel_sender_verified(packet, SENDER, keys))

    def test_wrong_key_for_sender_fails(self) -> None:
        packet, _, _ = _signed_packet()
        other = _ed25519_with_curve_public()[1]
        self.assertFalse(channel_sender_verified(packet, SENDER, {SENDER: other}))

    def test_forged_signatures_fail(self) -> None:
        packet, curve, signature = _signed_packet()
        keys = {SENDER: curve}
        flipped = bytes([signature[0] ^ 1]) + signature[1:]
        other_private = _ed25519_with_curve_public()[0]
        message = _xeddsa_signing_buffer(packet, SENDER)
        assert message is not None
        for name, forged in {
            "bit flipped": flipped,
            "zeros": b"\x00" * 64,
            "ones": b"\xff" * 64,
            "other key signed": other_private.sign(message),
            "reversed": signature[::-1],
        }.items():
            with self.subTest(name):
                forged_packet = _packet_with_extra(_signature_field(forged), b"hello channel")
                self.assertFalse(channel_sender_verified(forged_packet, SENDER, keys))

    def test_valid_signature_does_not_cover_other_text(self) -> None:
        _, curve, signature = _signed_packet(b"hello channel")
        replay = _packet_with_extra(_signature_field(signature), payload=b"hello chanel!")
        self.assertFalse(channel_sender_verified(replay, SENDER, {SENDER: curve}))

    def test_valid_signature_does_not_cover_other_sender_or_packet_id(self) -> None:
        _, curve, signature = _signed_packet(b"hello channel")
        keys = {SENDER: curve}
        other_id = _library_packet(
            _mesh_packet(
                _data_wire(b"hello channel", extra=_signature_field(signature)), packet_id=4243
            )
        )
        self.assertFalse(channel_sender_verified(other_id, SENDER, keys))
        spoofed = _library_packet(
            _mesh_packet(
                _data_wire(b"hello channel", extra=_signature_field(signature)),
                sender_num=0x00ABCDEF,
            )
        )
        self.assertFalse(channel_sender_verified(spoofed, "!00abcdef", {"!00abcdef": curve}))
        self.assertFalse(channel_sender_verified(spoofed, SENDER, keys))

    def test_signature_replayed_as_a_dm_does_not_verify(self) -> None:
        """The signature binds the destination, so a channel signature is not a DM proof."""
        _, curve, signature = _signed_packet(b"hello channel")
        as_dm = _library_packet(
            _mesh_packet(
                _data_wire(b"hello channel", extra=_signature_field(signature)), to=0xDA1B1613
            )
        )
        self.assertFalse(channel_sender_verified(as_dm, SENDER, {SENDER: curve}))

    def test_duplicate_signature_fields_fail_closed(self) -> None:
        packet, curve, signature = _signed_packet()
        keys = {SENDER: curve}
        good = _signature_field(signature)
        for name, extra in {
            "valid twice": good * 2,
            "valid then forged": good + _signature_field(b"\x01" * 64),
            "forged then valid": _signature_field(b"\x01" * 64) + good,
            "valid then short": good + _signature_field(b"\x01" * 3),
        }.items():
            with self.subTest(name):
                self.assertFalse(channel_sender_verified(_packet_with_extra(extra), SENDER, keys))
        self.assertTrue(channel_sender_verified(packet, SENDER, keys))

    def test_wrong_wire_type_signature_fails(self) -> None:
        _, curve, signature = _signed_packet()
        keys = {SENDER: curve}
        for name, extra in {
            "varint": _tag(SIGNATURE_FIELD, WIRE_VARINT) + _varint(7),
            "fixed64": _tag(SIGNATURE_FIELD, WIRE_FIXED64) + signature[:8],
            "fixed32": _tag(SIGNATURE_FIELD, WIRE_FIXED32) + signature[:4],
            "valid plus varint": _signature_field(signature)
            + _tag(SIGNATURE_FIELD, WIRE_VARINT)
            + _varint(7),
        }.items():
            with self.subTest(name):
                self.assertFalse(channel_sender_verified(_packet_with_extra(extra), SENDER, keys))

    def test_wrong_length_signature_fails(self) -> None:
        _, curve, signature = _signed_packet()
        for name, sig in {
            "short": signature[:63],
            "long": signature + b"\x00",
            "empty": b"",
        }.items():
            with self.subTest(name):
                packet = _packet_with_extra(_signature_field(sig))
                self.assertFalse(channel_sender_verified(packet, SENDER, {SENDER: curve}))

    def test_truncated_protobuf_never_reaches_the_adapter(self) -> None:
        """The library rejects a truncated Data before any packet is published."""
        signed = _signature_field(bytes(range(64)))
        head = mesh_pb2.MeshPacket(to=BROADCAST, id=1)
        wire = head.SerializeToString() + _len_field(4, _data_wire(b"hi") + signed[:-10])
        with self.assertRaises(DecodeError):
            mesh_pb2.MeshPacket().ParseFromString(wire)

    def test_node_info_and_pki_flags_are_not_proof(self) -> None:
        curve = _ed25519_with_curve_public()[1]
        for name, header in {
            "pki flag": {"pki_encrypted": True},
            "packet public key": {"public_key": curve},
            "both": {"pki_encrypted": True, "public_key": curve},
        }.items():
            with self.subTest(name):
                packet = _library_packet(_mesh_packet(_data_wire(b"hi"), **header))
                self.assertFalse(channel_sender_verified(packet, SENDER, {}))
                self.assertFalse(channel_sender_verified(packet, SENDER, {SENDER: curve}))

    def test_signed_flag_is_not_a_signature(self) -> None:
        curve = _ed25519_with_curve_public()[1]
        packet = _library_packet(_mesh_packet(_data_wire(b"hi")))
        packet["xeddsaSigned"] = True
        self.assertFalse(channel_sender_verified(packet, SENDER, {SENDER: curve}))

    def test_node_database_key_is_not_a_trust_anchor(self) -> None:
        """A key learned from NodeInfo never stands in for the configured one."""
        packet, curve, _ = _signed_packet()
        packet["decoded"]["user"] = {"id": SENDER, "publicKey": curve}
        self.assertFalse(channel_sender_verified(packet, SENDER, {}))


class TestSignatureSources(unittest.TestCase):
    """How ``raw`` and the decoded dict combine: ``raw`` wins, disagreement fails."""

    def test_forged_dict_signature_does_not_override_the_wire(self) -> None:
        packet, curve, signature = _signed_packet()
        keys = {SENDER: curve}
        packet["decoded"]["xeddsaSignature"] = b"\x00" * 64
        self.assertFalse(channel_sender_verified(packet, SENDER, keys))
        packet["decoded"]["xeddsaSignature"] = signature
        self.assertTrue(channel_sender_verified(packet, SENDER, keys))
        packet["decoded"]["xeddsa_signature"] = b"\x01" * 64
        self.assertFalse(channel_sender_verified(packet, SENDER, keys))

    def test_dict_signature_cannot_stand_in_for_a_missing_wire_signature(self) -> None:
        signed, curve, signature = _signed_packet()
        unsigned = _packet_with_extra(b"")
        unsigned["decoded"]["xeddsaSignature"] = signature
        self.assertFalse(channel_sender_verified(unsigned, SENDER, {SENDER: curve}))
        self.assertTrue(channel_sender_verified(signed, SENDER, {SENDER: curve}))

    def test_dict_signature_accepted_without_raw(self) -> None:
        """Mock envelopes and a library that decodes the field itself carry no ``raw``."""
        packet, curve, signature = _signed_packet()
        del packet["raw"]
        self.assertFalse(channel_sender_verified(packet, SENDER, {SENDER: curve}))
        packet["decoded"]["xeddsaSignature"] = signature
        self.assertTrue(channel_sender_verified(packet, SENDER, {SENDER: curve}))
        packet["decoded"]["xeddsaSignature"] = signature.hex()
        self.assertTrue(channel_sender_verified(packet, SENDER, {SENDER: curve}))
        packet["decoded"]["xeddsa_signature"] = b"\x01" * 64
        self.assertFalse(channel_sender_verified(packet, SENDER, {SENDER: curve}))
        packet["decoded"] = {**packet["decoded"], "xeddsa_signature": signature}
        del packet["decoded"]["xeddsaSignature"]
        self.assertTrue(channel_sender_verified(packet, SENDER, {SENDER: curve}))

    def test_unreadable_raw_fails_closed(self) -> None:
        packet, curve, signature = _signed_packet()
        keys = {SENDER: curve}
        good = _signature_field(signature)
        for name, raw in {
            "not a protobuf": object(),
            "serialize raises": _FakeRaw(RuntimeError("boom")),
            "serialize returns text": _FakeRaw("not bytes"),
            "serialize returns None": _FakeRaw(None),
            "malformed wire": _FakeRaw(good + b"\x80"),
            "duplicate wire": _FakeRaw(good * 2),
            "no decoded": SimpleNamespace(),
        }.items():
            with self.subTest(name):
                self.assertFalse(channel_sender_verified({**packet, "raw": raw}, SENDER, keys))
        self.assertTrue(channel_sender_verified({**packet, "raw": _FakeRaw(good)}, SENDER, keys))

    def test_packet_without_decoded_dict_fails(self) -> None:
        packet, curve, _ = _signed_packet()
        for decoded in (None, "text", [], b""):
            with self.subTest(decoded=decoded):
                self.assertFalse(
                    channel_sender_verified({**packet, "decoded": decoded}, SENDER, {SENDER: curve})
                )

    def test_garbage_dict_signature_fails(self) -> None:
        packet, curve, _ = _signed_packet()
        for value in (None, 5, "zz", [1, 2, 3], b"\x00" * 10, {"a": 1}):
            with self.subTest(value=value):
                packet["decoded"]["xeddsaSignature"] = value
                self.assertFalse(channel_sender_verified(packet, SENDER, {SENDER: curve}))

    def test_raw_without_serializable_data_has_no_wire(self) -> None:
        self.assertIsNone(inbound._raw_data_wire(None))
        self.assertIsNone(inbound._raw_data_wire(object()))


class TestAdapterBridgesSignedChannelText(unittest.IsolatedAsyncioTestCase):
    """End to end through ``MeshtasticAdapter._on_receive`` with real library packets."""

    async def asyncSetUp(self) -> None:
        self._patchers: list = []
        self._tmp_db = tempfile.NamedTemporaryFile(delete=False)
        self._tmp_db.close()
        telemetry_db.DB_PATH = self._tmp_db.name
        telemetry_db.init_db()
        self.addCleanup(_unlink_db_files, self._tmp_db.name)

    async def _adapter(self, **env: str) -> MeshtasticAdapter:
        patcher = patch.dict(os.environ, {**_BLANK_ENV, **env})
        patcher.start()
        self.addCleanup(patcher.stop)
        config = MagicMock()
        config.extra = {
            "serial_port": "mock_port",
            "baud_rate": 115200,
            "allowed_users": "!ab12cd34,!da1b1613",
            "allow_all_users": False,
            "home_channel": "meshtastic:channel:0",
        }
        adapter = MeshtasticAdapter(config)
        adapter.handle_message = AsyncMock()
        await adapter.connect()
        self.addAsyncCleanup(adapter.disconnect)
        await asyncio.sleep(0.1)
        return adapter

    async def _delivered(self, adapter: MeshtasticAdapter, packet: dict, count: int) -> None:
        adapter._on_receive(packet, adapter.get_interfaces()[0])
        deadline = time.monotonic() + 1.0
        while adapter.handle_message.call_count < count and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
        if count == 0:
            await asyncio.sleep(0.3)
        self.assertEqual(adapter.handle_message.call_count, count)

    async def test_signed_channel_text_is_bridged_with_configured_key(self) -> None:
        packet, curve, _ = _signed_packet(b"hello from the mesh")
        adapter = await self._adapter(
            MESHTASTIC_ALLOW_CHANNELS="true",
            MESHTASTIC_CHANNEL_NODE_KEYS=f"{SENDER}={curve.hex()}",
        )
        await self._delivered(adapter, packet, 1)
        event = adapter.handle_message.call_args[0][0]
        self.assertEqual(event.text, "hello from the mesh")
        self.assertEqual(event.source.chat_type, "group")
        self.assertEqual(event.source.user_id, SENDER)

    async def test_signed_channel_text_dropped_when_channels_disabled(self) -> None:
        packet, curve, _ = _signed_packet()
        adapter = await self._adapter(MESHTASTIC_CHANNEL_NODE_KEYS=f"{SENDER}={curve.hex()}")
        self.assertFalse(adapter.allow_channels)
        await self._delivered(adapter, packet, 0)

    async def test_signed_channel_text_dropped_without_configured_key(self) -> None:
        packet, _, _ = _signed_packet()
        adapter = await self._adapter(MESHTASTIC_ALLOW_CHANNELS="true")
        await self._delivered(adapter, packet, 0)

    async def test_signed_channel_text_dropped_with_wrong_length_key(self) -> None:
        packet, curve, _ = _signed_packet()
        adapter = await self._adapter(
            MESHTASTIC_ALLOW_CHANNELS="true",
            MESHTASTIC_CHANNEL_NODE_KEYS=f"{SENDER}={curve[:31].hex()}",
        )
        await self._delivered(adapter, packet, 0)

    async def test_forged_and_duplicate_signatures_are_dropped(self) -> None:
        packet, curve, signature = _signed_packet()
        adapter = await self._adapter(
            MESHTASTIC_ALLOW_CHANNELS="true",
            MESHTASTIC_CHANNEL_NODE_KEYS=f"{SENDER}={curve.hex()}",
        )
        good = _signature_field(signature)
        for extra in (
            _signature_field(b"\x00" * 64),
            good * 2,
            _tag(SIGNATURE_FIELD, WIRE_VARINT) + _varint(1),
            b"",
        ):
            await self._delivered(adapter, _packet_with_extra(extra), 0)

    async def test_node_database_key_does_not_authorize_channel_text(self) -> None:
        packet, curve, _ = _signed_packet()
        adapter = await self._adapter(MESHTASTIC_ALLOW_CHANNELS="true")
        iface = adapter.get_interfaces()[0]
        iface.nodes = {SENDER: {"user": {"id": SENDER, "publicKey": curve}}}
        await self._delivered(adapter, packet, 0)

    async def test_pki_encrypted_flag_does_not_authorize_channel_text(self) -> None:
        curve = _ed25519_with_curve_public()[1]
        packet = _library_packet(
            _mesh_packet(_data_wire(b"hi"), pki_encrypted=True, public_key=curve)
        )
        adapter = await self._adapter(
            MESHTASTIC_ALLOW_CHANNELS="true",
            MESHTASTIC_CHANNEL_NODE_KEYS=f"{SENDER}={curve.hex()}",
        )
        await self._delivered(adapter, packet, 0)

    async def test_dm_from_allowlisted_node_needs_no_signature(self) -> None:
        packet = _library_packet(_mesh_packet(_data_wire(b"private hello"), to=0xDA1B1613))
        packet["toId"] = "!da1b1613"
        adapter = await self._adapter()
        await self._delivered(adapter, packet, 1)
        event = adapter.handle_message.call_args[0][0]
        self.assertEqual(event.source.chat_type, "dm")
        self.assertEqual(event.text, "private hello")


if __name__ == "__main__":
    unittest.main()
