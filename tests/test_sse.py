import decimal
import io

import pytest

import ijson
from ijson.sse import SSEFramer


# The framer is backend-agnostic; the python backend gives deterministic
# events, Decimal numbers and the exact JSONError wording asserted below.
backend = ijson.get_backend('python')


FIRST_FRAME = b'data: {"id":1,"q":"ab"}\n\n'
SECOND_FRAME = b'data: {"items":[1, \n' + b'data: 2],"n":12.50}\n\n'
# Reassembles to {"q":"a\nb"}: the join newline lands inside the string.
BAD_FRAME = b'data: {"q":"a\n' + b'data: b"}\n\n'

FIRST_PAYLOAD = b'{"id":1,"q":"ab"}'
SECOND_PAYLOAD = b'{"items":[1, \n2],"n":12.50}'

FIRST_EVENTS = [
    ('', 'start_map', None),
    ('', 'map_key', 'id'),
    ('id', 'number', 1),
    ('', 'map_key', 'q'),
    ('q', 'string', 'ab'),
    ('', 'end_map', None),
]


def _drain(framer, chunk):
    return list(framer.feed(chunk))


def _feed(wire, chunk_size):
    framer = SSEFramer()
    payloads = []
    for i in range(0, len(wire), chunk_size):
        payloads.extend(_drain(framer, wire[i:i + chunk_size]))
    return framer, payloads


def test_single_frame_one_data_line():
    framer = SSEFramer()
    assert _drain(framer, FIRST_FRAME) == [FIRST_PAYLOAD]
    assert framer.held == ''


def test_multi_line_frame_joins_with_newline():
    framer = SSEFramer()
    assert _drain(framer, SECOND_FRAME) == [SECOND_PAYLOAD]
    # The newline is the join between data lines, not part of either line.
    assert SECOND_PAYLOAD == b'{"items":[1, ' + b'\n' + b'2],"n":12.50}'


def test_optional_space_after_prefix():
    assert _drain(SSEFramer(), b'data:{"x":1}\n\n') == [b'{"x":1}']
    assert _drain(SSEFramer(), b'data: {"x":1}\n\n') == [b'{"x":1}']
    # Only one space is stripped
    assert _drain(SSEFramer(), b'data:  {"x":1}\n\n') == [b' {"x":1}']


def test_other_fields_and_heartbeats_are_ignored():
    wire = b':comment\nid: 7\nevent: x\n' + FIRST_FRAME + b'\n' + SECOND_FRAME
    framer, payloads = _feed(wire, 3)
    assert payloads == [FIRST_PAYLOAD, SECOND_PAYLOAD]
    assert framer.held == ''


def test_pair_byte_by_byte_events():
    framer, payloads = _feed(FIRST_FRAME + SECOND_FRAME, 1)
    assert payloads == [FIRST_PAYLOAD, SECOND_PAYLOAD]
    events = [
        event
        for payload in payloads
        for event in backend.parse(io.BytesIO(payload))
    ]
    assert events == FIRST_EVENTS + [
        ('', 'start_map', None),
        ('', 'map_key', 'items'),
        ('items', 'start_array', None),
        ('items.item', 'number', 1),
        ('items.item', 'number', 2),
        ('items', 'end_array', None),
        ('', 'map_key', 'n'),
        ('n', 'number', decimal.Decimal('12.50')),
        ('', 'end_map', None),
    ]


def test_decimal_value_is_not_float():
    framer, payloads = _feed(SECOND_FRAME, 1)
    number = [
        value
        for prefix, event, value in backend.parse(io.BytesIO(payloads[0]))
        if prefix == 'n'
    ][0]
    assert number == decimal.Decimal('12.50')
    assert isinstance(number, decimal.Decimal)
    assert not isinstance(number, float)


def test_held_tail_when_stream_cuts_mid_frame():
    wire = FIRST_FRAME + SECOND_FRAME
    cut = wire.index(b'12.') + len(b'12.')  # everything up to and including 12.
    framer, payloads = _feed(wire[:cut], 1)
    # First frame already delivered and parses on its own.
    assert payloads == [FIRST_PAYLOAD]
    assert list(backend.parse(io.BytesIO(payloads[0]))) == FIRST_EVENTS
    assert framer.held == 'data: {"items":[1, \ndata: 2],"n":12.'


def test_bad_frame_keeps_previous_events():
    framer, payloads = _feed(FIRST_FRAME + BAD_FRAME, 1)
    assert payloads == [FIRST_PAYLOAD, b'{"q":"a\nb"}']
    assert list(backend.parse(io.BytesIO(payloads[0]))) == FIRST_EVENTS
    with pytest.raises(ijson.JSONError, match='problem parsing string value'):
        list(backend.parse(io.BytesIO(payloads[1])))


def test_half_frame_is_not_sent_to_parser():
    # No blank line yet: nothing is yielded, so no Unexpected symbol can fire.
    framer = SSEFramer()
    half = b'data: {"id":1'
    assert _drain(framer, half) == []
    assert framer.held == half.decode()


def test_held_tracks_partial_first_line():
    framer = SSEFramer()
    # Prefix not complete yet: no frame has started.
    assert _drain(framer, b'dat') == [] and framer.held == ''
    assert _drain(framer, b'a: {"x"') == []
    assert framer.held == 'data: {"x"'


@pytest.mark.parametrize('chunk_size', list(range(1, 12)))
def test_framing_is_independent_of_chunk_size(chunk_size):
    wire = FIRST_FRAME + SECOND_FRAME
    framer, payloads = _feed(wire, chunk_size)
    assert payloads == [FIRST_PAYLOAD, SECOND_PAYLOAD]
    assert framer.held == ''


def test_three_data_lines_join_newlines():
    assert _drain(SSEFramer(), b'data: a\ndata: b\ndata: c\n\n') == [
        b'a\nb\nc'
    ]
