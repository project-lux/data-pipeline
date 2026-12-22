"""`in_batches`: anything iterable, a list at a time, for the lookups that ask
about many records in one round trip."""


def in_batches(it, n):
    """Consecutive lists of at most n items, without reading it all in."""
    buf = []
    for x in it:
        buf.append(x)
        if len(buf) >= n:
            yield buf
            buf = []
    if buf:
        yield buf
