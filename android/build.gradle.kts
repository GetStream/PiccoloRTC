// AGP 9 compiles Kotlin itself (built-in Kotlin): no kotlin-android plugin.
plugins {
    id("com.android.library") version "9.5.3" apply false
    id("com.android.application") version "9.5.3" apply false
}
