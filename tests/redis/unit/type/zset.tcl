# Redis 6.0 ZSet command unit tests for kvstore_server.
# Covers kv_store v1 ZSet surface: ZADD, ZREM, ZSCORE, ZRANGE [WITHSCORES].

test {ZADD basic insert, variadic insert, score update, and duplicate member} {
    r del myzset
    assert_equal 3 [r zadd myzset 10 b 5 a 20 c]
    assert_equal 0 [r zadd myzset 15 b]
    assert_equal 1 [r zadd myzset 1 a 25 d]
    assert_equal 1 [r zadd myzset 2 dup 30 dup]
    assert_equal {a b c d dup} [r zrange myzset 0 -1]
    assert_equal 1 [r zscore myzset a]
    assert_equal 15 [r zscore myzset b]
    assert_equal 30 [r zscore myzset dup]
    r del myzset
}

test {ZADD supports negative floats, negative zero, inf, and -inf scores} {
    r del zscores
    assert_equal 6 [r zadd zscores -inf neg_inf -10.5 neg -0.0 zero 0.25 frac 1e2 sci +inf pos_inf]
    assert_equal {neg_inf neg zero frac sci pos_inf} [r zrange zscores 0 -1]
    assert_equal -inf [r zscore zscores neg_inf]
    assert_equal -10.5 [r zscore zscores neg]
    assert_equal 0 [r zscore zscores zero]
    assert_equal 0.25 [r zscore zscores frac]
    assert_equal 100 [r zscore zscores sci]
    assert_equal inf [r zscore zscores pos_inf]
    r del zscores
}

test {ZADD rejects NaN, empty, whitespace, and invalid float atomically} {
    r del zbad
    assert_error {*valid float*} {r zadd zbad nan m1}
    assert_error {*valid float*} {r zadd zbad "" m1}
    assert_error {*valid float*} {r zadd zbad " 1.0" m1}
    assert_error {*valid float*} {r zadd zbad "1.0 " m1}
    assert_error {*valid float*} {r zadd zbad 1.0 m1 notanumber m2}
    assert_equal 0 [r exists zbad]
}

test {ZSCORE against missing member and missing key returns nil} {
    r del zscore_key
    assert_equal {} [r zscore zscore_key m1]
    r zadd zscore_key 2.5 m1
    assert_equal 2.5 [r zscore zscore_key m1]
    assert_equal {} [r zscore zscore_key missing]
    r del zscore_key
}

test {ZRANGE orders equal scores lexicographically and handles index bounds} {
    r del ztie
    r zadd ztie 1 c 1 a 1 b 2 d -1 z
    assert_equal {z a b c d} [r zrange ztie 0 -1]
    assert_equal {a b c} [r zrange ztie 1 3]
    assert_equal {c d} [r zrange ztie -2 -1]
    assert_equal {z a b c d} [r zrange ztie -100 100]
    assert_equal {} [r zrange ztie 4 2]
    assert_equal {} [r zrange ztie 10 20]
    assert_equal {} [r zrange ztie_missing 0 -1]
    r del ztie
}

test {ZRANGE WITHSCORES and syntax error handling} {
    r del zwith
    r zadd zwith 1 a 2.5 b 3 c
    assert_equal {a 1 b 2.5 c 3} [r zrange zwith 0 -1 WITHSCORES]
    assert_equal {b 2.5 c 3} [r zrange zwith 1 -1 withscores]
    assert_error {*syntax*} {r zrange zwith 0 -1 BADOPT}
    assert_error {*syntax*} {r zrange zwith 0 -1 WITHSCORES EXTRA}
    assert_error {*not an integer*} {r zrange zwith bad 1}
    assert_error {*not an integer*} {r zrange zwith 0 bad}
    r del zwith
}

test {ZREM variadic removal, duplicates, and key deletion when empty} {
    r del zrem_key
    assert_equal 0 [r zrem zrem_key a b]
    r zadd zrem_key 1 a 2 b 3 c
    assert_equal 1 [r zrem zrem_key b b missing]
    assert_equal {a c} [r zrange zrem_key 0 -1]
    assert_equal 2 [r zrem zrem_key a c extra]
    assert_equal 0 [r exists zrem_key]
    assert_equal none [r type zrem_key]
}

test {ZSet commands return WRONGTYPE against non-zset key} {
    r del zset_wrongtype
    r set zset_wrongtype str
    assert_error {*WRONGTYPE*} {r zadd zset_wrongtype 1 a}
    assert_error {*WRONGTYPE*} {r zrem zset_wrongtype a}
    assert_error {*WRONGTYPE*} {r zscore zset_wrongtype a}
    assert_error {*WRONGTYPE*} {r zrange zset_wrongtype 0 -1}
    r del zset_wrongtype
}

test {ZSet commands reject wrong number of arguments} {
    assert_error {*wrong number*} {r zadd}
    assert_error {*wrong number*} {r zadd k}
    assert_error {*wrong number*} {r zadd k 1}
    assert_error {*wrong number*} {r zadd k 1 a 2}
    assert_error {*wrong number*} {r zrem k}
    assert_error {*wrong number*} {r zscore k}
    assert_error {*wrong number*} {r zscore k m extra}
    assert_error {*wrong number*} {r zrange k 0}
}
