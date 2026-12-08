'''
Server-Sent Events (SSE) framing for the JSON downlink channel.

The wire carries JSON payloads wrapped in SSE frames:

- every payload line starts with the literal ``data:`` prefix (optionally
  followed by one space), which is not part of the JSON;
- a frame may span several ``data:`` lines, whose contents are joined with
  a newline character. That newline only appears where two ``data:`` lines
  meet, never inside the text of a single line;
- a blank line terminates a frame. Until the blank line arrives the frame
  is only buffered, so a half-delivered frame can never be mistaken for
  invalid JSON and cannot discard already completed frames.

This module only performs the framing; every reassembled payload is handed
to the regular :mod:`ijson` parsing entry points, which keep their existing
behavior for plain JSON without an SSE prefix.
'''


class SSEFramer:
    '''
    Reassembles SSE ``data:`` lines into complete JSON payloads.

    Feed it wire bytes (any chunk size, including one byte at a time) via
    :meth:`feed`. Each time a blank line closes a frame the reassembled
    payload is yielded as ``bytes`` and can be passed straight to
    :func:`ijson.parse` or any other library entry point.

    A frame that has not been terminated yet stays buffered and is exposed
    by :attr:`held` as the raw text received so far, from its first
    ``data:`` byte up to the last buffered byte, including a line cut in the
    middle. Completed frames reset :attr:`held` back to an empty string.

    Other SSE field lines (``event:``, ``id:``, ...) and comment lines are
    ignored, as is a blank line carrying no ``data:`` line (a heartbeat).
    '''

    DATA_PREFIX = b'data:'

    def __init__(self):
        # Bytes of the current line that have not received a newline yet.
        self._buf = b''
        # Payloads of the data: lines belonging to the open frame.
        self._payloads = []
        # Raw bytes of completed lines belonging to the open frame, each
        # restored with its trailing newline and keeping the data: prefix.
        self._frame_lines = []

    def _open_frame_line(self, line):
        '''Whether a (possibly partial) line starts a data: frame.'''
        return line.startswith(self.DATA_PREFIX)

    @property
    def held(self):
        '''
        Raw text of the frame currently being assembled, from its first
        ``data:`` byte up to the last buffered byte. An empty string means
        no frame is open (the previous frame was terminated, or only
        non-data lines have been seen).
        '''
        if self._frame_lines:
            raw = b''.join(self._frame_lines) + self._buf
        elif self._open_frame_line(self._buf):
            # First line of a frame, cut before its first newline.
            raw = self._buf
        else:
            raw = b''
        return raw.decode('utf-8')

    def feed(self, chunk):
        '''
        Feed a chunk of wire bytes and yield one reassembled payload
        (``bytes``) per frame terminated by a blank line within this chunk.
        '''
        self._buf += chunk
        while b'\n' in self._buf:
            line, self._buf = self._buf.split(b'\n', 1)
            raw_line = line + b'\n'
            if self._open_frame_line(line):
                payload = line[len(self.DATA_PREFIX):]
                # SSE allows a single optional space after the colon.
                if payload.startswith(b' '):
                    payload = payload[1:]
                self._payloads.append(payload)
                self._frame_lines.append(raw_line)
            elif line == b'':
                # Blank line: terminate the frame, if one is open.
                if self._frame_lines:
                    payload = b'\n'.join(self._payloads)
                    self._payloads = []
                    self._frame_lines = []
                    yield payload
            # Any other SSE line is not part of the JSON payload and is
            # neither reassembled nor retained in the held tail.
