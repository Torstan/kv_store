# Redis 6.0 Set command unit tests for kvstore_server.
# Includes compatible cases ported from cache_server (Redis 6.2) plus kv_store v1 Set coverage.

test {Variadic SADD} {
    r del myset
    assert_equal 3 [r sadd myset a b c]
    assert_equal 2 [r sadd myset A a b c B]
    assert_equal [lsort {A a b c B}] [lsort [r smembers myset]]
}

test {SADD deduplicates repeated members within one call} {
    r del set_dedup
    assert_equal 2 [r sadd set_dedup x x y x y]
    assert_equal 0 [r sadd set_dedup x y]
    assert_equal {x y} [lsort [r smembers set_dedup]]
    r del set_dedup
}

test {SISMEMBER against existing, missing member, and missing key} {
    r del set_ismem
    assert_equal 0 [r sismember set_ismem a]
    r sadd set_ismem a "" c
    assert_equal 1 [r sismember set_ismem a]
    assert_equal 1 [r sismember set_ismem ""]
    assert_equal 0 [r sismember set_ismem b]
    r del set_ismem
}

test {SMEMBERS against non existing key returns empty list} {
    r del set_missing
    r smembers set_missing
} {}

test {SREM variadic version with more args needed to destroy the key} {
    r del myset
    r sadd myset 1 2 3
    r srem myset 1 2 3 4 5 6 7 8
} {3}

test {SREM deletes key when empty and handles duplicates or missing key} {
    r del set_rem
    assert_equal 0 [r srem set_rem a b]
    r sadd set_rem a b c
    assert_equal 1 [r srem set_rem a a missing]
    assert_equal 1 [r exists set_rem]
    assert_equal {b c} [lsort [r smembers set_rem]]
    assert_equal 2 [r srem set_rem b c]
    assert_equal 0 [r exists set_rem]
    assert_equal none [r type set_rem]
}

test {Set commands return WRONGTYPE against non-set key} {
    r del set_wrongtype
    r set set_wrongtype str
    assert_error {*WRONGTYPE*} {r sadd set_wrongtype a}
    assert_error {*WRONGTYPE*} {r srem set_wrongtype a}
    assert_error {*WRONGTYPE*} {r sismember set_wrongtype a}
    assert_error {*WRONGTYPE*} {r smembers set_wrongtype}
    r del set_wrongtype
}

test {Set commands reject wrong number of arguments} {
    assert_error {*wrong number*} {r sadd}
    assert_error {*wrong number*} {r sadd k}
    assert_error {*wrong number*} {r srem}
    assert_error {*wrong number*} {r srem k}
    assert_error {*wrong number*} {r sismember k}
    assert_error {*wrong number*} {r sismember k a b}
    assert_error {*wrong number*} {r smembers}
    assert_error {*wrong number*} {r smembers k extra}
}
