# Redis 6.0 Hash command unit tests for kvstore_server.
# Includes compatible cases ported from cache_server (Redis 6.2) plus kv_store v1 Hash coverage.

test {HGET against the small hash} {
    set err {}
    foreach k [array names smallhash *] {
        if {$smallhash($k) ne [r hget smallhash $k]} {
            set err "$smallhash($k) != [r hget smallhash $k]"
            break
        }
    }
    set _ $err
} {}

test {HGET against the big hash} {
    set err {}
    foreach k [array names bighash *] {
        if {$bighash($k) ne [r hget bighash $k]} {
            set err "$bighash($k) != [r hget bighash $k]"
            break
        }
    }
    set _ $err
} {}

test {HGET against non existing key and field} {
    set rv {}
    lappend rv [r hget smallhash __123123123__]
    lappend rv [r hget bighash __123123123__]
    lappend rv [r hget hash_does_not_exist f1]
    set _ $rv
} {{} {} {}}

test {HGETALL - small hash} {
    assert_equal [lsort [array get smallhash]] [lsort [r hgetall smallhash]]
}

test {HGETALL - big hash} {
    assert_equal [lsort [array get bighash]] [lsort [r hgetall bighash]]
}

test {HGETALL against non existing key} {
    r del hash_missing
    r hgetall hash_missing
} {}

test {HSET insert, update, variadic, and duplicate fields} {
    r del myhash
    assert_equal 2 [r hset myhash f1 v1 f2 v2]
    assert_equal 0 [r hset myhash f1 v1_updated]
    assert_equal 1 [r hset myhash f1 v1_final f3 v3]
    assert_equal 1 [r hset myhash dup first dup second]
    assert_equal v1_final [r hget myhash f1]
    assert_equal v2 [r hget myhash f2]
    assert_equal v3 [r hget myhash f3]
    assert_equal second [r hget myhash dup]
    r del myhash
}

test {HSET and HGET with empty field and empty value} {
    r del myhash_empty
    assert_equal 2 [r hset myhash_empty "" empty_key_val k_empty ""]
    assert_equal empty_key_val [r hget myhash_empty ""]
    assert_equal "" [r hget myhash_empty k_empty]
    r del myhash_empty
}

test {HDEL - more than a single value and duplicate args} {
    r del myhash
    r hset myhash a 1 b 2 c 3
    assert_equal 0 [r hdel myhash x y]
    assert_equal 2 [r hdel myhash a c c f]
    r hgetall myhash
} {b 2}

test {HDEL - hash becomes empty before deleting all specified fields} {
    r del myhash
    r hset myhash a 1 b 2 c 3
    assert_equal 3 [r hdel myhash a b c d e]
    assert_equal 0 [r exists myhash]
    assert_equal none [r type myhash]
}

test {HDEL against non existing key returns 0} {
    r del hash_missing
    r hdel hash_missing f1 f2
} {0}

test {Hash commands return WRONGTYPE against non-hash key} {
    r del hash_wrongtype
    r set hash_wrongtype string_val
    assert_error {*WRONGTYPE*} {r hset hash_wrongtype f v}
    assert_error {*WRONGTYPE*} {r hget hash_wrongtype f}
    assert_error {*WRONGTYPE*} {r hdel hash_wrongtype f}
    assert_error {*WRONGTYPE*} {r hgetall hash_wrongtype}
    r del hash_wrongtype
}

test {Hash commands reject wrong number of arguments} {
    assert_error {*wrong number*} {r hset}
    assert_error {*wrong number*} {r hset myhash}
    assert_error {*wrong number*} {r hset myhash f1}
    assert_error {*wrong number*} {r hset myhash f1 v1 f2}
    assert_error {*wrong number*} {r hget myhash}
    assert_error {*wrong number*} {r hget myhash f1 extra}
    assert_error {*wrong number*} {r hdel myhash}
    assert_error {*wrong number*} {r hgetall}
    assert_error {*wrong number*} {r hgetall myhash extra}
}
