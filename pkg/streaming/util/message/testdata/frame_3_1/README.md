These files are deterministic protobuf serializations of `messagespb.Message`
from the 3.1 builders in Milvus commit `2953f3b5b0`. Each record contains the
original payload and properties, including `_bf="1"`. The DropCollection record
is a broadcast before the broadcast ID is assigned.

The encrypted Insert V1 uses the commit's `partialUpdateCASTestCipher` test
hook (XOR with 0xff, safe key `safe-key`, EZ 5, collection 42). The three
physical records are the output of `SplitIntoChunks(encrypted, 13)`. This
keeps decryption tests reproducible without external KMS credentials.
