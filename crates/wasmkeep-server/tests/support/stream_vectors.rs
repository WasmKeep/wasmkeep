// Each cut leaves a partial line, code point or event in the host.
pub(super) const PIECES: &[&[u8]] = &[
    b"\xef\xbb",
    b"\xbf: hello\r\nid: k\nretry: 42\r\nevent: part\ndata: caf\xc3",
    b"\xa9\r",
    b"\ndata: two\n\n: ping\r\nid: bad\0id\nretry: +8\n\ndata",
    b":\r\rdata: unfinished\n",
];
pub(super) const EXPECTED: &str = "part|café\ntwo|k|42;message||k|42;";
