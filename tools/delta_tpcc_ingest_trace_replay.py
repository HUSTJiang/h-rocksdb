#!/usr/bin/env python3
"""Scale an existing DTPCI001 trace for long access-ingest runs.

The per-batch payload is replayed verbatim; only the 24-byte batch header is
rewritten (warehouse, district, and a globally unique order id).  This keeps
the TPC-C batch shape, unique-index probes, stock-update events, and the final
row oracle valid without the original SQL generator.
"""
import argparse
import pathlib
import struct
import sys

BATCH_BYTES = 24224
HEADER_BYTES = 24
BASE_OID = 10_000_000
OID_STRIDE = 1200


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=pathlib.Path, required=True,
                        help='existing DTPCI001 trace directory')
    parser.add_argument('--out', type=pathlib.Path, required=True)
    parser.add_argument('--clients', type=int, default=16)
    parser.add_argument('--batches', type=int, default=1200)
    parser.add_argument('--warehouses', type=int, default=16)
    args = parser.parse_args()
    if args.out.exists():
        raise SystemExit('refusing to overwrite %s' % args.out)
    if not (1 <= args.clients <= 64 and 1 <= args.batches <= 10000 and
            1 <= args.warehouses <= 10000):
        raise SystemExit('trace dimensions out of range')

    src_clients, src_batches, src_warehouses, src_seed = map(
        int, (args.source / 'config.txt').read_text().split())
    sources = []
    for client in range(1, src_clients + 1):
        raw = (args.source / ('client_%d.trace' % client)).read_bytes()
        magic, header_client, batches, warehouses, seed = struct.unpack(
            '<8sIIII', raw[:HEADER_BYTES])
        if (magic != b'DTPCI001' or header_client != client or
                batches != src_batches or warehouses != src_warehouses):
            raise SystemExit('client %d trace header mismatch' % client)
        if len(raw) != HEADER_BYTES + batches * BATCH_BYTES:
            raise SystemExit('client %d trace size mismatch' % client)
        sources.append(raw)

    args.out.mkdir(parents=True)
    oid = BASE_OID
    for client in range(1, args.clients + 1):
        source = sources[(client - 1) % src_clients]
        warehouse = 1 + (client - 1) % args.warehouses
        with (args.out / ('client_%d.trace' % client)).open('wb') as out:
            out.write(struct.pack('<8sIIII', b'DTPCI001', client,
                                  args.batches, args.warehouses, src_seed))
            for batch_no in range(args.batches):
                start = HEADER_BYTES + (batch_no % src_batches) * BATCH_BYTES
                batch = bytearray(source[start:start + BATCH_BYTES])
                district = 1 + (batch_no % 10)
                old_oid = struct.unpack_from('<Q', batch, 8)[0]
                stock_first, quantity = struct.unpack_from('<II', batch, 16)
                if old_oid < BASE_OID:
                    raise SystemExit('unexpected source order id')
                struct.pack_into('<IIQII', batch, 0, warehouse, district,
                                 oid, stock_first, quantity)
                out.write(batch)
                oid += OID_STRIDE
    (args.out / 'config.txt').write_text(
        '%d %d %d %d\n' % (args.clients, args.batches, args.warehouses,
                           src_seed))
    print('wrote %d clients x %d batches (%d tx, %d rows) to %s' %
          (args.clients, args.batches, args.clients * args.batches,
           args.clients * args.batches * 1200, args.out))


if __name__ == '__main__':
    sys.exit(main())
