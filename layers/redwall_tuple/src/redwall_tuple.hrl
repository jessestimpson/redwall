%% The type codes of the tuple layer of FoundationDB (`design/tuple.md').
%% The first byte of an encoded element is its type code. The codes 16#03,
%% 16#04, 16#23 and 16#24 are reserved for historical reasons.
-ifndef(REDWALL_TUPLE_HRL).
-define(REDWALL_TUPLE_HRL, true).

-define(NULL, 16#00).

%% A byte string and a Unicode string end at the first 16#00 byte that is
%% not followed by 16#FF.
-define(BYTES, 16#01).
-define(STRING, 16#02).

-define(NESTED, 16#05).

%% An integer of 1 to 8 bytes has a type code of its own for each number
%% of bytes: `?INT_ZERO - Size' for a negative integer and
%% `?INT_ZERO + Size' for a positive integer. An integer of 9 to 255
%% bytes has one of the two long codes, and its number of bytes in the
%% second byte.
-define(NEGATIVE_INT_LONG, 16#0B).
-define(INT_ZERO, 16#14).
-define(POSITIVE_INT_LONG, 16#1D).

-define(FLOAT, 16#20).
-define(DOUBLE, 16#21).

-define(FALSE, 16#26).
-define(TRUE, 16#27).

%% A UUID has 16 bytes after the type code.
-define(UUID, 16#30).

%% An identifier of 64 bits.
-define(IDENTIFIER, 16#31).

%% A versionstamp of 80 bits has an integer of 8 bytes and a batch of 2
%% bytes. A versionstamp of 96 bits also has a transaction order of 2
%% bytes.
-define(VERSIONSTAMP, 16#32).
-define(VERSIONSTAMP_TX_ORDER, 16#33).

%% This byte is not a type code. The byte follows a 16#00 byte that does
%% not end a string or a nested tuple.
-define(ESCAPE, 16#FF).

-endif.
