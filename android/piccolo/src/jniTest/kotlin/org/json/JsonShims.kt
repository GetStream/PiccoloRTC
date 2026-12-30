package org.json

/**
 * Minimal RFC 8259 JSONObject/JSONArray shim for host JVM `-Xcheck:jni` tests.
 * Keeps `tools/test-android-jni.sh` completely free of external Maven dependencies.
 */
class JSONObject() {
    private val map = LinkedHashMap<String, Any?>()

    constructor(json: String) : this() {
        val parsed = JsonParser(json).parseValue()
        require(parsed is JSONObject) { "Expected JSON object" }
        map.putAll(parsed.map)
    }

    fun put(key: String, value: Any?): JSONObject {
        map[key] = value
        return this
    }

    fun opt(key: String): Any? = map[key]

    fun optString(key: String, fallback: String = ""): String =
        (map[key] as? String) ?: fallback

    fun optInt(key: String, fallback: Int = 0): Int = when (val v = map[key]) {
        is Number -> v.toInt()
        is String -> v.toIntOrNull() ?: fallback
        else -> fallback
    }

    fun optLong(key: String, fallback: Long = 0L): Long = when (val v = map[key]) {
        is Number -> v.toLong()
        is String -> v.toLongOrNull() ?: fallback
        else -> fallback
    }

    fun optDouble(key: String, fallback: Double = 0.0): Double = when (val v = map[key]) {
        is Number -> v.toDouble()
        is String -> v.toDoubleOrNull() ?: fallback
        else -> fallback
    }

    fun optBoolean(key: String, fallback: Boolean = false): Boolean = when (val v = map[key]) {
        is Boolean -> v
        is String -> v.equals("true", true)
        else -> fallback
    }

    fun optJSONArray(key: String): JSONArray? = map[key] as? JSONArray
    fun optJSONObject(key: String): JSONObject? = map[key] as? JSONObject

    override fun toString(): String = buildString {
        append('{')
        var first = true
        for ((k, v) in map) {
            if (!first) append(',')
            first = false
            appendJsonString(this, k)
            append(':')
            appendJsonValue(this, v)
        }
        append('}')
    }
}

class JSONArray() {
    private val list = ArrayList<Any?>()

    constructor(json: String) : this() {
        val parsed = JsonParser(json).parseValue()
        require(parsed is JSONArray) { "Expected JSON array" }
        list.addAll(parsed.list)
    }

    fun length(): Int = list.size

    fun put(value: Any?): JSONArray {
        list.add(value)
        return this
    }

    fun optInt(index: Int, fallback: Int = 0): Int =
        (list.getOrNull(index) as? Number)?.toInt() ?: fallback

    fun optString(index: Int, fallback: String = ""): String =
        list.getOrNull(index)?.toString() ?: fallback

    fun optJSONObject(index: Int): JSONObject? = list.getOrNull(index) as? JSONObject

    override fun toString(): String = buildString {
        append('[')
        for (i in list.indices) {
            if (i > 0) append(',')
            appendJsonValue(this, list[i])
        }
        append(']')
    }
}

private fun appendJsonValue(sb: StringBuilder, v: Any?) {
    when (v) {
        null -> sb.append("null")
        is Boolean, is Number -> sb.append(v.toString())
        is String -> appendJsonString(sb, v)
        is JSONObject, is JSONArray -> sb.append(v.toString())
        else -> appendJsonString(sb, v.toString())
    }
}

private fun appendJsonString(sb: StringBuilder, s: String) {
    sb.append('"')
    for (ch in s) {
        when (ch) {
            '"' -> sb.append("\\\"")
            '\\' -> sb.append("\\\\")
            '\b' -> sb.append("\\b")
            '\u000C' -> sb.append("\\f")
            '\n' -> sb.append("\\n")
            '\r' -> sb.append("\\r")
            '\t' -> sb.append("\\t")
            else -> if (ch.code < 0x20) {
                sb.append("\\u")
                sb.append(ch.code.toString(16).padStart(4, '0'))
            } else {
                sb.append(ch)
            }
        }
    }
    sb.append('"')
}

private class JsonParser(private val s: String) {
    private var pos = 0

    fun parseValue(): Any? {
        skipWs()
        require(pos < s.length) { "Unexpected end of JSON" }
        return when (s[pos]) {
            '{' -> parseObject()
            '[' -> parseArray()
            '"' -> parseString()
            't' -> consume("true", true)
            'f' -> consume("false", false)
            'n' -> consume("null", null)
            else -> parseNumber()
        }
    }

    private fun skipWs() {
        while (pos < s.length && s[pos].isWhitespace()) pos++
    }

    private fun consume(lit: String, value: Any?): Any? {
        require(s.startsWith(lit, pos)) { "Invalid token at $pos" }
        pos += lit.length
        return value
    }

    private fun parseObject(): JSONObject {
        val obj = JSONObject()
        pos++ // '{'
        skipWs()
        if (pos < s.length && s[pos] == '}') {
            pos++
            return obj
        }
        while (true) {
            skipWs()
            val key = parseString()
            skipWs()
            require(pos < s.length && s[pos] == ':') { "Expected ':' at $pos" }
            pos++
            val valObj = parseValue()
            obj.put(key, valObj)
            skipWs()
            require(pos < s.length) { "Unterminated JSON object" }
            when (s[pos++]) {
                ',' -> continue
                '}' -> return obj
                else -> throw IllegalArgumentException("Expected ',' or '}' at ${pos - 1}")
            }
        }
    }

    private fun parseArray(): JSONArray {
        val arr = JSONArray()
        pos++ // '['
        skipWs()
        if (pos < s.length && s[pos] == ']') {
            pos++
            return arr
        }
        while (true) {
            arr.put(parseValue())
            skipWs()
            require(pos < s.length) { "Unterminated JSON array" }
            when (s[pos++]) {
                ',' -> continue
                ']' -> return arr
                else -> throw IllegalArgumentException("Expected ',' or ']' at ${pos - 1}")
            }
        }
    }

    private fun parseString(): String {
        require(pos < s.length && s[pos] == '"') { "Expected '\"' at $pos" }
        pos++
        val sb = StringBuilder()
        while (pos < s.length) {
            val ch = s[pos++]
            when (ch) {
                '"' -> return sb.toString()
                '\\' -> {
                    require(pos < s.length) { "Truncated escape" }
                    when (val esc = s[pos++]) {
                        '"', '\\', '/' -> sb.append(esc)
                        'b' -> sb.append('\b')
                        'f' -> sb.append('\u000C')
                        'n' -> sb.append('\n')
                        'r' -> sb.append('\r')
                        't' -> sb.append('\t')
                        'u' -> {
                            require(pos + 4 <= s.length) { "Truncated \\u escape" }
                            val hex = s.substring(pos, pos + 4)
                            pos += 4
                            sb.append(hex.toInt(16).toChar())
                        }
                        else -> throw IllegalArgumentException("Invalid escape: \\$esc")
                    }
                }
                else -> sb.append(ch)
            }
        }
        throw IllegalArgumentException("Unterminated string")
    }

    private fun parseNumber(): Number {
        val start = pos
        if (s[pos] == '-') pos++
        while (pos < s.length && s[pos].isDigit()) pos++
        var isFloat = false
        if (pos < s.length && s[pos] == '.') {
            isFloat = true
            pos++
            while (pos < s.length && s[pos].isDigit()) pos++
        }
        if (pos < s.length && (s[pos] == 'e' || s[pos] == 'E')) {
            isFloat = true
            pos++
            if (pos < s.length && (s[pos] == '+' || s[pos] == '-')) pos++
            while (pos < s.length && s[pos].isDigit()) pos++
        }
        val num = s.substring(start, pos)
        return if (isFloat) num.toDouble() else num.toLongOrNull() ?: num.toDouble()
    }
}
