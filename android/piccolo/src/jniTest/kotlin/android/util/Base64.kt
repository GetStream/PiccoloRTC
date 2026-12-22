package android.util

import java.util.Base64 as JavaBase64

object Base64 {
    const val DEFAULT = 0
    const val NO_WRAP = 2

    @JvmStatic
    fun encodeToString(input: ByteArray, flags: Int): String =
        JavaBase64.getEncoder().encodeToString(input)

    @JvmStatic
    fun decode(str: String, flags: Int): ByteArray =
        JavaBase64.getMimeDecoder().decode(str)
}
