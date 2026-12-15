# Redis 6.0 EXPIRE / TTL / SET expiration unit tests for kvstore_server.
# Includes compatible cases ported from cache_server (Redis 6.2) plus kv_store v1 TTL coverage.

test {EXPIRE - It should be still possible to read 'x'} {
    r get x
} {foobar}

test {TTL returns -2 if key does not exist} {
    r del x_missing
    r ttl x_missing
} {-2}

test {TTL returns -1 if key has no expire} {
    r del x_persist
    r set x_persist hello
    r ttl x_persist
} {-1}

test {EXPIRE against non existing key returns 0} {
    r del exp_missing
    r expire exp_missing 10
} {0}

test {EXPIRE sets and updates TTL on existing key} {
    r del exp_update
    r set exp_update val
    assert_equal 1 [r expire exp_update 100]
    assert_range [r ttl exp_update] 90 100
    assert_equal 1 [r expire exp_update 20]
    assert_range [r ttl exp_update] 10 20
    r del exp_update
}

test {EXPIRE with zero or negative seconds deletes existing key immediately} {
    r set exp_zero val
    assert_equal 1 [r expire exp_zero 0]
    assert_equal 0 [r exists exp_zero]
    assert_equal -2 [r ttl exp_zero]

    r set exp_neg val
    assert_equal 1 [r expire exp_neg -5]
    assert_equal 0 [r exists exp_neg]
    assert_equal -2 [r ttl exp_neg]
}

test {EXPIRE works on compound data types} {
    r del exp_h exp_l exp_s exp_z
    r hset exp_h f v
    r lpush exp_l e
    r sadd exp_s m
    r zadd exp_z 1 m
    assert_equal 1 [r expire exp_h 60]
    assert_equal 1 [r expire exp_l 60]
    assert_equal 1 [r expire exp_s 60]
    assert_equal 1 [r expire exp_z 60]
    assert_range [r ttl exp_h] 50 60
    assert_range [r ttl exp_l] 50 60
    assert_range [r ttl exp_s] 50 60
    assert_range [r ttl exp_z] 50 60
    r del exp_h exp_l exp_s exp_z
}

test {EXPIRE with empty string as TTL should report an error} {
    r set foo bar
    catch {r expire foo ""} e
    set e
} {*not an integer*}

test {EXPIRE with non-integer TTL should report an error} {
    r set foo bar
    assert_error {*not an integer*} {r expire foo abc}
}

test {SET with EX with big integer should report an error} {
    catch {r set foo bar EX 10000000000000000} e
    set e
} {ERR invalid expire time in set}

test {SET with EX with smallest integer should report an error} {
    catch {r SET foo bar EX -9999999999999999} e
    set e
} {ERR invalid expire time in set}

test {SET with EX/PX zero, negative, or non-integer reports error} {
    assert_error {*invalid expire time*} {r set foo bar EX 0}
    assert_error {*invalid expire time*} {r set foo bar PX 0}
    assert_error {*invalid expire time*} {r set foo bar PX -10}
    assert_error {*not an integer*} {r set foo bar EX notanint}
    assert_error {*not an integer*} {r set foo bar PX notanint}
}

test {SET overwriting volatile key clears TTL} {
    r set exp_clear v1 EX 100
    assert_range [r ttl exp_clear] 90 100
    r set exp_clear v2
    assert_equal -1 [r ttl exp_clear]
    assert_equal v2 [r get exp_clear]
    r del exp_clear
}

test {Passive expiration hides expired string key} {
    r del exp_short_str
    r set exp_short_str alive PX 150
    assert_equal alive [r get exp_short_str]
    after 250
    assert_equal {} [r get exp_short_str]
    assert_equal 0 [r exists exp_short_str]
    assert_equal -2 [r ttl exp_short_str]
    assert_equal none [r type exp_short_str]
}

test {Passive expiration isolates old compound subkeys on recreate} {
    r del exp_compound
    r hset exp_compound old_field old_val
    assert_equal 1 [r expire exp_compound 1]
    after 1150
    assert_equal 0 [r exists exp_compound]
    assert_equal {} [r hget exp_compound old_field]
    assert_equal 1 [r hset exp_compound new_field new_val]
    assert_equal {} [r hget exp_compound old_field]
    assert_equal {new_field new_val} [r hgetall exp_compound]
    r del exp_compound
}

test {EXPIRE and TTL reject wrong number of arguments} {
    assert_error {*wrong number*} {r expire}
    assert_error {*wrong number*} {r expire foo}
    assert_error {*wrong number*} {r expire foo 10 20}
    assert_error {*wrong number*} {r ttl}
    assert_error {*wrong number*} {r ttl foo bar}
}
