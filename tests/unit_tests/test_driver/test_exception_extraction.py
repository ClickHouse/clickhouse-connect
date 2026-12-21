from clickhouse_connect.driver.transform import (
    TAGGED_EXCEPTION_TAIL_SIZE,
    ExceptionTail,
    extract_error_message,
    extract_exception_with_tag,
)
from tests.helpers import TAGGED_EXCEPTION_BODY, TAGGED_EXCEPTION_TAG


class TestExceptionExtraction:
    """Tests for exception message extraction with the new tag format"""

    def test_extract_exception_with_tag_basic(self):
        """Test extracting a simple exception with the new format"""
        result = extract_exception_with_tag(TAGGED_EXCEPTION_BODY, TAGGED_EXCEPTION_TAG)
        assert result is not None
        assert "Big bam occurred right while reading the data" in result

    def test_extract_exception_with_tag_multiline_error(self):
        """Test extracting an exception with multiple lines in the error message"""
        exception_tag = "ABC1234567"
        error_msg_part1 = "Error on line 1"
        error_msg_part2 = "Error on line 2"

        response_body = b"__exception__\r\nABC1234567\r\nError on line 1\nError on line 2\n99 ABC1234567\r\n__exception__\r\n"

        result = extract_exception_with_tag(response_body, exception_tag)
        assert result is not None
        assert error_msg_part1 in result
        assert error_msg_part2 in result

    def test_extract_error_message_fallback(self):
        """Test that the old extract_error_message still works for backwards compatibility"""
        response_body = b"Code: 60. DB::Exception: Table default.test doesn't exist"

        result = extract_error_message(response_body)
        assert "Code: 60" in result
        assert "doesn't exist" in result


def test_exception_tail_keeps_only_the_last_chunks():
    tag = "osgtueedaufafzsj"
    message = "Code: 395. DB::Exception: failure at row 10000. (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO)"
    block = f"__exception__\r\n{tag}\r\n{message}\n{len(message)} {tag}\r\n__exception__\r\n".encode()
    tail = ExceptionTail(tag, True)
    big = b"x" * (TAGGED_EXCEPTION_TAIL_SIZE * 4)
    tail.add(big)
    for n in range(10_000):
        tail.add(b"%d\n" % n)
    tail.add(block)
    kept = b"".join(tail._chunks)
    assert len(kept) <= 2 * TAGGED_EXCEPTION_TAIL_SIZE
    assert kept.endswith(block)
    error = tail.error()
    assert error is not None
    assert error.code == 395
    assert str(error) == message


def test_exception_tail_ignores_data_without_a_tag_header():
    tail = ExceptionTail(None, True)
    tail.add(b"rows\n")
    assert not tail._chunks
    assert tail.error() is None
