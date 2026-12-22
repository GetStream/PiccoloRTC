# JNI entry points are looked up by name: keep the bridge and its native methods.
-keep class io.getstream.piccolo.NativeBridge { *; }
