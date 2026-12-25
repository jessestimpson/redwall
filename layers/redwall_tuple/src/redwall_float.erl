%% The encoding of the floating point numbers of the tuple layer as IEEE
%% 754 binaries. A float of 32 bits, and a number that Erlang has no float
%% for, has a tagged tuple.
%%
%% This module is derived from `erlfdb_float.erl' of erlfdb 1.2.3
%% (https://github.com/foundationdb-beam/erlfdb). The module names are
%% changed from `erlfdb_' to `redwall_', and the functions are rewritten in
%% the style of redwall. The exported functions and the error terms are the
%% ones of erlfdb, so that redwall can replace erlfdb in an application.
%% The licence of the source follows.

% Licensed under the Apache License, Version 2.0 (the "License"); you may not
% use this file except in compliance with the License. You may obtain a copy of
% the License at
%
%   http://www.apache.org/licenses/LICENSE-2.0
%
% Unless required by applicable law or agreed to in writing, software
% distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
% WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
% License for the specific language governing permissions and limitations under
% the License.

-module(redwall_float).

-define(DOCATTRS, ?OTP_RELEASE >= 27).

-if(?DOCATTRS).
-moduledoc """
Advanced floating point number encoding for `m:redwall_tuple`.
""".
-endif.

-export([
    decode/1,
    encode/1
]).

decode(<<_Sign:1, 0:8, _Fraction:23>> = Bits) ->
    {float, denormalized, Bits};
decode(<<_Sign:1, 255:8, 0:23>> = Bits) ->
    {float, infinite, Bits};
decode(<<_Sign:1, 255:8, _Fraction:23>> = Bits) ->
    {float, nan, Bits};
decode(<<Float:32/float>>) ->
    {float, Float};
decode(<<_Sign:1, 0:11, _Fraction:52>> = Bits) ->
    {double, denormalized, Bits};
decode(<<_Sign:1, 2047:11, 0:52>> = Bits) ->
    {double, infinite, Bits};
decode(<<_Sign:1, 2047:11, _Fraction:52>> = Bits) ->
    {double, nan, Bits};
decode(<<Double:64/float>>) ->
    Double.

encode({float, Float}) ->
    <<Float:32/float>>;
encode({float, _Tag, Bits}) ->
    Bits;
encode(Double) when is_float(Double) ->
    <<Double:64/float>>;
encode({double, _Tag, Bits}) ->
    Bits.
