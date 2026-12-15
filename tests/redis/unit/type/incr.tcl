# Redis 6.0 INCRBY unit tests for kvstore_server.
# Ported from cache_server (Redis 6.2) incr.tcl adapted to kv_store's INCRBY command.

test {INCRBY against non existing key} {
    r del novar
    set res {}
    append res [r incrby novar 1]
    append res [r get novar]
} {11}

test {INCRBY against key created by incrby itself} {
    r incrby novar 1
} {2}

test {INCRBY against key originally set with SET} {
    r set novar 100
    r incrby novar 1
} {101}

test {INCRBY over 32bit value} {
    r set novar 17179869184
    r incrby novar 1
} {17179869185}

test {INCRBY over 32bit value with over 32bit increment} {
    r set novar 17179869184
    r incrby novar 17179869184
} {34359738368}

test {INCRBY negative delta over 32bit value yields negative result} {
    r set novar 17179869184
    r incrby novar -17179869185
} {-1}

test {INCRBY fails against key with spaces (left)} {
    r set novar "    11"
    catch {r incrby novar 1} err
    format $err
} {ERR*}

test {INCRBY fails against key with spaces (right)} {
    r set novar "11    "
    catch {r incrby novar 1} err
    format $err
} {ERR*}

test {INCRBY fails against key with spaces (both)} {
    r set novar "    11    "
    catch {r incrby novar 1} err
    format $err
} {ERR*}

test {INCRBY fails against non-integer value, empty value, or leading plus} {
    r set novar "abc"
    assert_error {*not an integer*} {r incrby novar 1}
    r set novar ""
    assert_error {*not an integer*} {r incrby novar 1}
    r set novar "+11"
    assert_error {*not an integer*} {r incrby novar 1}
}

test {INCRBY fails against non-integer delta} {
    r set novar 10
    assert_error {*not an integer*} {r incrby novar notanint}
    assert_error {*not an integer*} {r incrby novar 1.5}
}

test {INCRBY detects 64-bit overflow and underflow} {
    r set novar 9223372036854775806
    assert_equal 9223372036854775807 [r incrby novar 1]
    assert_error {*overflow*} {r incrby novar 1}

    r set novar -9223372036854775807
    assert_equal -9223372036854775808 [r incrby novar -1]
    assert_error {*overflow*} {r incrby novar -1}
}

test {INCRBY preserves existing TTL} {
    r set incr_ttl 10 EX 100
    assert_equal 15 [r incrby incr_ttl 5]
    assert_range [r ttl incr_ttl] 90 100
    r del incr_ttl
}

test {INCRBY fails against non-string key} {
    r del incr_list
    r rpush incr_list a
    assert_error {*WRONGTYPE*} {r incrby incr_list 1}
    r del incr_list
}

test {INCRBY rejects wrong number of arguments} {
    assert_error {*wrong number*} {r incrby}
    assert_error {*wrong number*} {r incrby novar}
    assert_error {*wrong number*} {r incrby novar 1 2}
}
