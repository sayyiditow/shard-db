/* Replies and stored values captured on the base (test-bulk-prep-replies). */
#define BPP_JSON_ARRAY \
    "{\"inserted\":4,\"skipped\":0,\"errors\":7,\"error\":\"some_records_dropped\",\"error_groups\":[{\"error\":\"invalid key\",\"keys\":[null,null]},{\"error\":\"key too long\",\"keys\":[\"much_too_long_key_here\"]},{\"error\":\"value is not an object\",\"keys\":[\"k4\"]},{\"error\":\"missing key\",\"keys\":[null,null]},{\"error\":\"unknown field 'zz'\",\"keys\":[\"k5\"]}]}\n" \
    "k1={\"a\":1,\"s\":\"x\"}\n" \
    "k6b={\"a\":66,\"s\":null}\n" \
    "k7={\"a\":7,\"s\":\"e\\\"q\\\\\"}\n" \
    "kA8={\"a\":8,\"s\":null}\n" \
    "k4={\"error\":\"Not found\"}\n" \
    "k5={\"error\":\"Not found\"}\n"
#define BPP_JSON_DICT \
    "{\"inserted\":2,\"skipped\":0,\"errors\":5,\"error\":\"some_records_dropped\",\"error_groups\":[{\"error\":\"invalid key\",\"keys\":[null,null]},{\"error\":\"key too long\",\"keys\":[\"much_too_long_key_here\"]},{\"error\":\"value is not an object\",\"keys\":[\"d4\"]},{\"error\":\"unknown field 'zz'\",\"keys\":[\"d5\"]}]}\n" \
    "d1={\"a\":1,\"s\":null}\n" \
    "dA6={\"a\":6,\"s\":\"é\"}\n" \
    "d5={\"error\":\"Not found\"}\n"
#define BPP_CSV \
    "{\"inserted\":3,\"skipped\":0,\"errors\":7,\"error\":\"some_records_dropped\",\"error_groups\":[{\"error\":\"invalid key\",\"keys\":[\"bad\\u0001\"]},{\"error\":\"key too long\",\"keys\":[\"much_too_long_key_here\"]},{\"error\":\"row has too few cells\",\"keys\":[\"c7\",\"c4\"]},{\"error\":\"missing key\",\"keys\":[\"\"]},{\"error\":\"row has too many cells\",\"keys\":[\"c5\"]},{\"error\":\"value for field 'a' is not a valid int: expected a whole decimal number\",\"keys\":[\"c6\"]}]}\n" \
    "c1={\"a\":1,\"s\":\"x\"}\n" \
    "c9={\"a\":9,\"s\":null}\n" \
    "c10={\"a\":10,\"s\":\"last\"}\n" \
    "c4={\"error\":\"Not found\"}\n"
#define BPP_AUTO_UUID \
    "{\"inserted\":1,\"skipped\":0,\"errors\":3,\"error\":\"some_records_dropped\",\"error_groups\":[{\"error\":\"value is not an object\",\"keys\":[\"3F2504E0-4F89-41D3-9A0C-0305E82C3301\"]},{\"error\":\"invalid key\",\"keys\":[\"nope\"]},{\"error\":\"unknown field 'zz'\",\"keys\":[\"3f2504e0-4f89-41d3-9a0c-0305e82c3302\"]}],\"keys\":[null,\"3f2504e0-4f89-41d3-9a0c-0305e82c3302\",null,\"3f2504e0-4f89-41d3-9a0c-0305e82c3303\"]}\n" \
    "{\"inserted\":1,\"skipped\":0,\"errors\":1,\"error\":\"some_records_dropped\",\"error_groups\":[{\"error\":\"row has too few cells\",\"keys\":[\"3F2504E0-4F89-41D3-9A0C-0305E82C3304\"]}],\"keys\":[null,\"3f2504e0-4f89-41d3-9a0c-0305e82c3305\"]}\n"
#define BPP_AUTO_SEQ \
    "{\"inserted\":3,\"skipped\":0,\"errors\":4,\"error\":\"some_records_dropped\",\"error_groups\":[{\"error\":\"value is not an object\",\"keys\":[\"-0\",null]},{\"error\":\"invalid key\",\"keys\":[\"x\"]},{\"error\":\"unknown field 'zz'\",\"keys\":[\"2\"]}],\"keys\":[null,null,\"100\",\"1\",null,\"2\",\"3\"]}\n" \
    "next=4\n"
