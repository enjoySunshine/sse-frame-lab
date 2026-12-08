'''
SSE downlink channel example.

A downlink frames JSON payloads into ``data:`` lines and terminates each
frame with a blank line. This script exercises three scenarios through
``ijson.sse.SSEFramer`` and the library's regular ``parse`` entry point:

- ``pair``: two frames (the second split over two ``data:`` lines), fed one
  byte at a time, printing every parsed event in order;
- ``cut``: the same stream cut halfway through the second frame. The first
  frame's events are already delivered and the unparsed tail is reported
  verbatim;
- ``bad``: a frame whose string contains a real newline (because the newline
  appears where two ``data:`` lines meet). It fails to parse with
  "problem parsing string value", while the previous frame's events survive.

Usage::

    python3 examples/sse-feed.py [pair|cut|bad]

With no argument all three scenarios are printed. The output is
deterministic across machines: the pure Python backend is used so that
number values and error messages do not depend on an external yajl build.
'''
import io
import os
import sys

# Allow running straight from a checkout without installing the package.
sys.path.insert(0, os.path.join(os.path.dirname(__file__), os.pardir, 'src'))

import ijson
from ijson.sse import SSEFramer

# Deterministic events/errors regardless of which backends are installed.
backend = ijson.get_backend('python')


# --- Wire frames ---------------------------------------------------------

FIRST_FRAME = b'data: {"id":1,"q":"ab"}\n\n'

SECOND_FRAME = b'data: {"items":[1, \n' + b'data: 2],"n":12.50}\n\n'

# Reassembles to {"q":"a\nb"}: the newline between the two data: lines ends
# up inside the string, where raw newlines are invalid in JSON.
BAD_FRAME = b'data: {"q":"a\n' + b'data: b"}\n\n'


def feed_byte_by_byte(wire):
    '''Run the whole wire through a framer, one byte per feed() call.'''
    framer = SSEFramer()
    payloads = []
    for byte in wire:
        for payload in framer.feed(bytes((byte,))):
            payloads.append(payload)
    return framer, payloads


def parse_frame(payload):
    '''Parse one reassembled payload through the library's regular entry.

    Events are only committed after the whole frame parses successfully, so
    a failing frame cannot take a preceding frame's events down with it.
    '''
    return list(backend.parse(io.BytesIO(payload)))


def print_event(prefix, event, value):
    shown_prefix = '.' if prefix == '' else prefix
    print('%s %s %r' % (event, shown_prefix, value))


def pair():
    framer, payloads = feed_byte_by_byte(FIRST_FRAME + SECOND_FRAME)
    for payload in payloads:
        for prefix, event, value in parse_frame(payload):
            print_event(prefix, event, value)


def cut():
    wire = FIRST_FRAME + SECOND_FRAME
    # Stop in the middle of the second frame's number, at "12.".
    cut_at = wire.index(b'12.') + len(b'12.')
    framer, payloads = feed_byte_by_byte(wire[:cut_at])
    for payload in payloads:
        for prefix, event, value in parse_frame(payload):
            print_event(prefix, event, value)
    print('held %r' % framer.held)


def bad():
    framer, payloads = feed_byte_by_byte(FIRST_FRAME + BAD_FRAME)
    for payload in payloads:
        try:
            events = parse_frame(payload)
        except ijson.JSONError as exc:
            print('err %s' % exc)
        else:
            for prefix, event, value in events:
                print_event(prefix, event, value)


SCENARIOS = {
    'pair': pair,
    'cut': cut,
    'bad': bad,
}


def main(argv):
    if len(argv) > 2 or (len(argv) == 2 and argv[1] not in SCENARIOS):
        print('usage: %s [%s]' % (argv[0], '|'.join(SCENARIOS)),
              file=sys.stderr)
        return 2
    names = (argv[1],) if len(argv) == 2 else ('pair', 'cut', 'bad')
    for name in names:
        SCENARIOS[name]()
    return 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv))
