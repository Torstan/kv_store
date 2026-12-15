# Redis 6.0 List command unit tests for kvstore_server.
# Covers kv_store v1 List surface: LPUSH, RPUSH, LPOP, LRANGE.

test {LPUSH and RPUSH ordering with single and variadic arguments} {
    r del mylist
    assert_equal 3 [r lpush mylist a b c]
    assert_equal {c b a} [r lrange mylist 0 -1]
    assert_equal 6 [r rpush mylist d e f]
    assert_equal {c b a d e f} [r lrange mylist 0 -1]
    assert_equal 7 [r lpush mylist head]
    assert_equal {head c b a d e f} [r lrange mylist 0 -1]
    r del mylist
}

test {LPOP pops from head and deletes key when empty} {
    r del lpop_key
    assert_equal {} [r lpop lpop_key]
    assert_equal 3 [r rpush lpop_key first "" last]
    assert_equal first [r lpop lpop_key]
    assert_equal "" [r lpop lpop_key]
    assert_equal 1 [r exists lpop_key]
    assert_equal last [r lpop lpop_key]
    assert_equal {} [r lpop lpop_key]
    assert_equal 0 [r exists lpop_key]
    assert_equal none [r type lpop_key]
}

test {LRANGE positive, negative, clamped, and empty ranges} {
    r del lrange_key
    assert_equal {} [r lrange lrange_key 0 -1]
    r rpush lrange_key a b c d e
    assert_equal {a b c d e} [r lrange lrange_key 0 -1]
    assert_equal {b c d} [r lrange lrange_key 1 3]
    assert_equal {d e} [r lrange lrange_key -2 -1]
    assert_equal {a b c} [r lrange lrange_key -100 2]
    assert_equal {d e} [r lrange lrange_key 3 100]
    assert_equal {a b c d e} [r lrange lrange_key -100 100]
    assert_equal {} [r lrange lrange_key 4 2]
    assert_equal {} [r lrange lrange_key 10 20]
    assert_equal {} [r lrange lrange_key -100 -50]
    r del lrange_key
}

test {LRANGE rejects non-integer start or stop} {
    r del lrange_err
    r rpush lrange_err a b
    assert_error {*not an integer*} {r lrange lrange_err abc 1}
    assert_error {*not an integer*} {r lrange lrange_err 0 xyz}
    r del lrange_err
}

test {List commands preserve empty elements and recreation after DEL} {
    r del list_recreate
    r rpush list_recreate old1 old2
    assert_equal 1 [r del list_recreate]
    assert_equal 2 [r rpush list_recreate "" fresh]
    assert_equal {{} fresh} [r lrange list_recreate 0 -1]
    r del list_recreate
}

test {List commands return WRONGTYPE against non-list key} {
    r del list_wrongtype
    r set list_wrongtype str
    assert_error {*WRONGTYPE*} {r lpush list_wrongtype a}
    assert_error {*WRONGTYPE*} {r rpush list_wrongtype a}
    assert_error {*WRONGTYPE*} {r lpop list_wrongtype}
    assert_error {*WRONGTYPE*} {r lrange list_wrongtype 0 -1}
    r del list_wrongtype
}

test {List commands reject wrong number of arguments} {
    assert_error {*wrong number*} {r lpush}
    assert_error {*wrong number*} {r lpush k}
    assert_error {*wrong number*} {r rpush}
    assert_error {*wrong number*} {r rpush k}
    assert_error {*wrong number*} {r lpop}
    assert_error {*wrong number*} {r lpop k 2}
    assert_error {*wrong number*} {r lrange k 0}
    assert_error {*wrong number*} {r lrange k 0 1 2}
}
