# Redis 6.0 keyspace and generic command unit tests for kvstore_server.
# Includes compatible cases ported from cache_server (Redis 6.2) plus kv_store v1 generic coverage.

test {PING without arguments returns PONG} {
    r ping
} {PONG}

test {PING with argument echoes bulk string} {
    assert_equal "hello world" [r ping "hello world"]
    assert_equal "" [r ping ""]
}

test {PING wrong number of arguments} {
    assert_error {*wrong number*} {r ping a b}
}

test {DEL against a single item} {
    r set x foo
    assert {[r get x] eq "foo"}
    r del x
    r get x
} {}

test {Vararg DEL} {
    r set foo1 a
    r set foo2 b
    r set foo3 c
    list [r del foo1 foo2 foo3 foo4] [r mget foo1 foo2 foo3]
} {3 {{} {} {}}}

test {DEL with duplicate keys counts once} {
    r set dup_del v
    assert_equal 1 [r del dup_del dup_del dup_del]
    assert_equal 0 [r exists dup_del]
}

test {DEL removes all compound data types} {
    r del del_h del_l del_s del_z
    r hset del_h f1 v1
    r lpush del_l e1
    r sadd del_s m1
    r zadd del_z 1.5 zm1
    assert_equal 4 [r del del_h del_l del_s del_z del_missing]
    assert_equal 0 [r exists del_h del_l del_s del_z]
    assert_equal none [r type del_h]
    assert_equal none [r type del_l]
    assert_equal none [r type del_s]
    assert_equal none [r type del_z]
}

test {EXISTS} {
    set res {}
    r set newkey test
    append res [r exists newkey]
    r del newkey
    append res [r exists newkey]
} {10}

test {EXISTS variadic and duplicate keys} {
    r del ex_k1 ex_k2 ex_k3
    r set ex_k1 v1
    r set ex_k2 v2
    assert_equal 2 [r exists ex_k1 ex_k2 ex_k3]
    assert_equal 3 [r exists ex_k1 ex_k1 ex_k2 ex_k3]
    r del ex_k1 ex_k2
}

test {Zero length value in key. SET/GET/EXISTS} {
    r set emptykey {}
    set res [r get emptykey]
    append res [r exists emptykey]
    r del emptykey
    append res [r exists emptykey]
} {10}

test {TYPE reports none and all five data structures} {
    r del t_none t_str t_hash t_list t_set t_zset
    r set t_str v
    r hset t_hash f v
    r rpush t_list e
    r sadd t_set m
    r zadd t_zset 1 m
    list [r type t_none] [r type t_str] [r type t_hash] \
         [r type t_list] [r type t_set] [r type t_zset]
} {none string hash list set zset}

test {Unknown command returns error and preserves connection} {
    assert_error {*unknown command*} {r foobaredcommand arg1}
    assert_equal PONG [r ping]
}

test {Generic commands reject wrong number of arguments} {
    assert_error {*wrong number*} {r del}
    assert_error {*wrong number*} {r exists}
    assert_error {*wrong number*} {r type}
    assert_error {*wrong number*} {r type a b}
}
