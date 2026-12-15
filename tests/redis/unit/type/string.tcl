# Redis 6.0 String command unit tests for kvstore_server.
# Includes compatible cases ported from cache_server (Redis 6.2) plus kv_store v1 String coverage.

test {SET and GET an item} {
    r set x foobar
    r get x
} {foobar}

test {SET and GET an empty item} {
    r set x {}
    r get x
} {}

test {SET and GET binary-safe values with spaces and CRLF} {
    set val "line1\r\nline2\twith spaces  "
    r set bin_str $val
    assert_equal $val [r get bin_str]
    r del bin_str
}

test {Very big payload in GET/SET} {
    set buf [string repeat "abcd" 1000000]
    r set foo $buf
    assert_equal $buf [r get foo]
}

test {Very big payload random access} {
    set err {}
    array set payload {}
    for {set j 0} {$j < 100} {incr j} {
        set size [expr 1+[randomInt 100000]]
        set buf [string repeat "pl-$j" $size]
        set payload($j) $buf
        r set bigpayload_$j $buf
    }
    for {set j 0} {$j < 1000} {incr j} {
        set index [randomInt 100]
        set buf [r get bigpayload_$index]
        if {$buf != $payload($index)} {
            set err "Values differ: I set '$payload($index)' but I read back '$buf'"
            break
        }
    }
    unset payload
    set _ $err
} {}

test {MGET against non existing key} {
    r mget foo baazz bar
} {BAR {} FOO}

test {MGET against non-string key} {
    r del myset
    r sadd myset ciao
    r sadd myset bau
    r mget foo baazz bar myset
} {BAR {} FOO {}}

test {MGET preserves order across multiple shards and duplicate keys} {
    set keys {}
    set expected {}
    for {set i 0} {$i < 24} {incr i} {
        set k "mget_shard_key_$i"
        if {$i % 3 == 0} {
            r del $k
            lappend keys $k
            lappend expected {}
        } else {
            r set $k "val_$i"
            lappend keys $k
            lappend expected "val_$i"
        }
    }
    # Repeat an existing key at the end to check duplicate key handling.
    lappend keys "mget_shard_key_1"
    lappend expected "val_1"
    assert_equal $expected [r mget {*}$keys]
    r del {*}$keys
}

test {SET overwrites non-string key cleanly} {
    r del str_overwrite
    r hset str_overwrite f1 v1
    assert_equal hash [r type str_overwrite]
    assert_equal OK [r set str_overwrite plain_val]
    assert_equal string [r type str_overwrite]
    assert_equal plain_val [r get str_overwrite]
    r del str_overwrite
}

test {GET against non-string key returns WRONGTYPE} {
    r del str_wrongtype
    r sadd str_wrongtype member1
    assert_error {*WRONGTYPE*} {r get str_wrongtype}
    r del str_wrongtype
}

test {Extended SET can detect syntax errors} {
    set e {}
    catch {r set foo bar non-existing-option} e
    set e
} {*syntax*}

test {Extended SET EX option} {
    r del foo
    r set foo bar ex 10
    set ttl [r ttl foo]
    assert {$ttl <= 10 && $ttl > 5}
}

test {Extended SET PX option} {
    r del foo
    r set foo bar px 10000
    set ttl [r ttl foo]
    assert {$ttl <= 10 && $ttl > 5}
}

test {String commands reject wrong number of arguments} {
    assert_error {*wrong number*} {r get}
    assert_error {*wrong number*} {r get a b}
    assert_error {*wrong number*} {r set}
    assert_error {*wrong number*} {r set onlykey}
    assert_error {*syntax*} {r set k v EX 10 extra}
    assert_error {*wrong number*} {r mget}
}
