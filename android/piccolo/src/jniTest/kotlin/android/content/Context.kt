package android.content

import android.content.pm.PackageManager
import android.media.AudioManager

open class Context(
    private val audioManager: AudioManager = AudioManager(),
    var recordPermission: Int = PackageManager.PERMISSION_GRANTED,
) {
    open val applicationContext: Context get() = this

    open fun getSystemService(name: String): Any = when (name) {
        AUDIO_SERVICE -> audioManager
        else -> error("unsupported service: $name")
    }

    open fun checkSelfPermission(permission: String): Int = recordPermission

    companion object {
        const val AUDIO_SERVICE = "audio"
    }
}
