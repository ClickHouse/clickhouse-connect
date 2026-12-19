import re

from clickhouse_connect.driver.common import unescape_identifier


def parse_callable(expr) -> tuple[str, tuple[str | int, ...], str]:
    """
    Parses a single level ClickHouse optionally 'callable' function/identifier.  The identifier is returned as the
    first value in the response tuple.  If the expression is callable -- i.e. an identifier followed by 0 or more
    arguments in parentheses, the second returned value is a tuple of the comma separated arguments.  The third and
    final tuple value is any text remaining after the initial expression for further parsing/processing.

    Examples:
      "Tuple(String, Enum('one' = 1, 'two' = 2))" will return "Tuple", ("String", "Enum('one' = 1,'two' = 2)"), ""
      "MergeTree() PARTITION BY key" will return "MergeTree", (), "PARTITION BY key"

    :param expr:  ClickHouse DDL or Column Name expression
    :return: Tuple of the identifier, a tuple of arguments, and remaining text
    """
    expr = expr.strip()
    pos = expr.find("(")
    space = expr.find(" ")
    if pos == -1 and space == -1:
        return expr, (), ""
    if space != -1 and (pos == -1 or space < pos):
        return expr[:space], (), expr[space:].strip()
    name = expr[:pos]
    pos += 1  # Skip first paren
    values = []
    value = ""
    quote: str | None = None
    level = 0

    def add_value():
        try:
            values.append(int(value))
        except ValueError:
            values.append(value)

    while True:
        char = expr[pos]
        pos += 1
        if quote:
            value += char
            if char == "\\" and pos < len(expr):
                value += expr[pos]
                pos += 1
            elif char == quote and pos < len(expr) and expr[pos] == quote:
                value += expr[pos]
                pos += 1
            elif char == quote:
                quote = None
        else:
            if level == 0:
                if char == " ":
                    space = pos
                    temp_char = expr[space]
                    while temp_char == " ":
                        space += 1
                        temp_char = expr[space]
                    if not value or temp_char in "()',=><0":
                        char = temp_char
                        pos = space + 1
                if char == ",":
                    add_value()
                    value = ""
                    continue
                if char == ")":
                    break
            if char in ("'", '"', "`"):
                quote = char
            elif char == "(":
                level += 1
            elif char == ")" and level:
                level -= 1
            value += char
    if value != "":
        add_value()
    return name, tuple(values), expr[pos:].strip()


# Escapes the server writes in enum key names (writeQuotedString), other than the quote itself
_ENUM_KEY_UNESCAPES = {"\\": "\\", "b": "\b", "f": "\f", "n": "\n", "r": "\r", "t": "\t", "0": "\0"}
# A \xHH byte that is not valid UTF-8 is kept as a surrogateescape character, written back as \xHH
_ENUM_KEY_ESCAPES = str.maketrans(
    {char: f"\\{code}" for code, char in _ENUM_KEY_UNESCAPES.items()}
    | {"'": "\\'"}
    | {chr(0xDC00 + byte): f"\\x{byte:02x}" for byte in range(0x80, 0x100)}
)
# Other escapes the server parser decodes in a quoted string (parseComplexEscapeSequence)
_ENUM_KEY_PARSE_UNESCAPES = _ENUM_KEY_UNESCAPES | {"a": "\a", "v": "\v", "e": "\x1b", "N": ""}
_HEX_DIGITS = {char: int(char, 16) for char in "0123456789abcdefABCDEF"}
_ENUM_RADIX_LABEL = re.compile(r"(?:[xX]'([0-9a-fA-F]*)'|[bB]'([01]*)')")
_ENUM_RADIX_ORDINAL = re.compile(r"([+-]?)\s*(0[xX][0-9a-fA-F]+(?:_[0-9a-fA-F]+)*|0b[01]+(?:_[01]+)*)")


def _parse_enum_ordinal(text: str, original: str) -> int:
    # A leading zero without a radix prefix still denotes a decimal number.
    try:
        return int(text)
    except ValueError:
        match = _ENUM_RADIX_ORDINAL.fullmatch(original.strip())
        if match is None:
            raise
        return int(match[1] + match[2], 0)


def escape_enum_key(key: str) -> str:
    return key.translate(_ENUM_KEY_ESCAPES)


def _unescape_enum_char(char: str) -> str:
    """Decode the character after a backslash like the server parser (parseComplexEscapeSequence)"""
    decoded = _ENUM_KEY_PARSE_UNESCAPES.get(char, char)
    # The server keeps the backslash of an unknown escape, such as \z, unless it decodes to a control character
    if decoded and decoded not in "'\"`/=\\" and ord(decoded) > 31:
        return "\\" + decoded
    return decoded


def parse_enum(expr) -> tuple[tuple[str, ...], tuple[int, ...]]:
    """
    Parse a ClickHouse enum definition expression of the form ('key1' = 1, 'key2' = 2)
    :param expr: ClickHouse enum expression/arguments
    :return: Parallel tuples of string enum keys and integer enum values
    """
    keys = []
    values: list[int | None] = []
    pos = expr.find("(") + 1
    in_key = False
    assigned = False
    ordinal_start = pos
    key: list[str] = []
    value: list[str] = []
    hex_escape = False
    while True:
        char = expr[pos]
        pos += 1
        if in_key:
            if char == "'":
                if expr[pos] == "'":
                    key.append("'")
                    pos += 1
                else:
                    label = "".join(key)
                    if hex_escape:
                        # Join the \xHH bytes of a multibyte UTF-8 character
                        label = label.encode("utf-8", "surrogateescape").decode("utf-8", "surrogateescape")
                        hex_escape = False
                    keys.append(label)
                    key = []
                    in_key = False
            elif char == "\\" and expr[pos] == "'" and expr[pos : pos + 4] != "' = " and expr[pos:] != "')":
                key.append(expr[pos])
                pos += 1
            elif char == "\\" and expr[pos] == "x" and len(hex_code := expr[pos + 1 : pos + 3]) == 2 and "'" not in hex_code:
                # Like unhex2 before 26.10, a character that is not a hex digit counts as 0xFF
                # and the sum wraps to a byte (26.10 ORs the digits instead)
                byte = (_HEX_DIGITS.get(hex_code[0], 0xFF) * 16 + _HEX_DIGITS.get(hex_code[1], 0xFF)) & 0xFF
                key.append(chr(byte if byte < 0x80 else 0xDC00 + byte))
                hex_escape = True
                pos += 3
            elif char == "\\" and expr[pos] not in "x'":
                key.append(_unescape_enum_char(expr[pos]))
                pos += 1
            else:
                key.append(char)
        elif char in "xXbB" and expr[pos : pos + 1] == "'" and not assigned and not value:
            literal = _ENUM_RADIX_LABEL.match(expr, pos - 1)
            if literal is None:
                raise ValueError("Invalid hexadecimal or binary Enum label")
            hex_digits, bits = literal.groups()
            if hex_digits is not None:
                raw = bytes.fromhex("0" * (len(hex_digits) % 2) + hex_digits)
            else:
                # The server omits an all-zero leading partial byte when full bytes follow.
                partial = len(bits) % 8
                if len(bits) > 8 and partial and "1" not in bits[:partial]:
                    bits = bits[partial:]
                raw = int(bits or "0", 2).to_bytes((len(bits) + 7) // 8, "big")
            keys.append(raw.decode("utf-8", "surrogateescape"))
            pos = literal.end()
        elif char == "=":
            if not assigned:
                ordinal_start = pos
            assigned = True
        elif char != " ":
            if char in (",", ")"):
                values.append(_parse_enum_ordinal("".join(value), expr[ordinal_start : pos - 1]) if value or assigned else None)
                value = []
                assigned = False
                if char == ")":
                    break
            elif char == "'" and not value:
                in_key = True
            else:
                value.append(char)
    if len(keys) != len(values):
        raise ValueError("Enum keys and values must have the same length")
    implicit = [number is None for number in values[1:]]
    if any(implicit) and not all(implicit):
        raise ValueError("Enum elements after the first must all have explicit values or all omit them")
    first = values[0]
    base = 1 if first is None else first
    assigned_values = [base + index if number is None else number for index, number in enumerate(values)]
    sorted_values, sorted_keys = zip(*sorted(zip(assigned_values, keys)))
    return tuple(sorted_keys), tuple(sorted_values)


def parse_columns(expr: str, preserve_names: bool = False):
    """
    Parse a ClickHouse column list of the form (col1 String, col2 Array(Tuple(String, Int32))).  This also handles
    unnamed columns (such as Tuple definitions).  Mixed named and unnamed columns are not currently supported.
    :param expr: ClickHouse enum expression/arguments
    :param preserve_names: Keep identifier quoting in returned names. JSON parsing
        uses this to distinguish quoted typed paths from unquoted directives.
    :return: Parallel tuples of column names and column types (strings)
    """
    names = []
    columns = []
    pos = 1
    named = False
    level = 0
    label = ""
    quote = None
    while True:
        char = expr[pos]
        pos += 1
        if quote:
            if char == "\\" and pos < len(expr):
                label += char + expr[pos]
                pos += 1
                continue
            if char == quote and pos < len(expr) and expr[pos] == quote:
                label += char + expr[pos]
                pos += 1
                continue
            if char == quote:
                quote = None
        else:
            if level == 0:
                if char.isspace() or char == "=":
                    if label and not named:
                        names.append(label if preserve_names else unescape_identifier(label))
                        label = ""
                        named = True
                        char = "=" if preserve_names and names[-1].upper() == "SKIP" and char == "=" else ""
                    elif preserve_names and named and names[-1].upper() == "SKIP":
                        if char.isspace():
                            char = "" if not label or label.endswith(" ") else " "
                    else:
                        char = ""
                elif char == ",":
                    columns.append(label.rstrip() if preserve_names and named and names[-1].upper() == "SKIP" else label)
                    named = False
                    label = ""
                    continue
                elif char == ")":
                    if label or named or columns:
                        columns.append(label.rstrip() if preserve_names and named and names[-1].upper() == "SKIP" else label)
                    break
            if char in ("'", '"', "`"):
                quote = char
            elif char == "(":
                level += 1
            elif char == ")":
                level -= 1
        label += char
    return tuple(names), tuple(columns)
