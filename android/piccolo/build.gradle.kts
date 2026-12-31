import javax.inject.Inject

plugins {
    id("com.android.library")
    id("maven-publish")
}

group = "io.getstream.piccolo"
version = (findProperty("piccolo.version") as String?) ?: "0.1.0"

/// ABIs built into the AAR (`-Ppiccolo.abis=arm64-v8a` for a faster local build).
val abiList = (findProperty("piccolo.abis") as String? ?: "arm64-v8a,x86_64").split(",").map { it.trim() }
val repoRootDir = rootProject.layout.projectDirectory.dir("..")

/// Builds crates/media-android for each ABI with cargo-ndk (16 KB ELF segment alignment,
/// as Android 15+ devices with 16 KB pages require). cargo does its own incremental
/// build, so the task always runs.
abstract class CargoNdk : DefaultTask() {
    @get:Input abstract val abis: ListProperty<String>
    @get:Input abstract val minSdk: Property<Int>
    @get:Internal abstract val repoRoot: DirectoryProperty
    @get:OutputDirectory abstract val outDir: DirectoryProperty
    @get:Inject abstract val exec: ExecOperations

    @TaskAction
    fun build() {
        val root = repoRoot.get().asFile
        val home = System.getenv("HOME")
        val cargoHome = System.getenv("CARGO_HOME") ?: File(home, ".cargo").path
        val rustupHome = System.getenv("RUSTUP_HOME") ?: File(home, ".rustup").path
        val sdk = System.getenv("ANDROID_HOME")
            ?: System.getenv("ANDROID_SDK_ROOT")
            ?: throw GradleException("no Android SDK: set ANDROID_HOME (see README.md)")
        val ndk = System.getenv("ANDROID_NDK_HOME")
            ?: File(sdk, "ndk").listFiles()?.filter { it.isDirectory }?.maxByOrNull { it.name }?.path
            ?: throw GradleException("no NDK: set ANDROID_NDK_HOME (see README.md)")
        val out = outDir.get().asFile
        val targetAbis = abis.get().toSet()
        if (out.isDirectory) {
            out.listFiles()?.forEach { entry ->
                if (entry.name !in targetAbis) {
                    entry.deleteRecursively()
                }
            }
        }
        val pathEnv = System.getenv("PATH").orEmpty()
        val cargoBin = pathEnv.split(File.pathSeparator)
            .filter { it.isNotEmpty() }
            .map { File(it, "cargo") }
            .firstOrNull { it.canExecute() }
            ?.path
            ?: "$cargoHome/bin/cargo"
        val args = mutableListOf(cargoBin, "ndk", "--platform", minSdk.get().toString(), "-o", out.path)
        abis.get().forEach { args += listOf("-t", it) }
        args += listOf("build", "--profile", "android", "-p", "media-android")
        val rustFlags = listOf(
            "-C link-arg=-Wl,-z,max-page-size=16384",
            "-C link-arg=-Wl,--gc-sections",
            "-C link-arg=-Wl,--icf=safe",
            "-C link-arg=-Wl,--as-needed",
        ).joinToString(" ")
        exec.exec {
            workingDir = root
            commandLine(args)
            environment("CARGO_HOME", cargoHome)
            environment("RUSTUP_HOME", rustupHome)
            environment("ANDROID_NDK_HOME", ndk)
            environment("PATH", "$cargoHome/bin:" + pathEnv)
            environment("CARGO_TARGET_AARCH64_LINUX_ANDROID_RUSTFLAGS", rustFlags)
            environment("CARGO_TARGET_X86_64_LINUX_ANDROID_RUSTFLAGS", rustFlags)
            environment("CARGO_TARGET_ARMV7_LINUX_ANDROIDEABI_RUSTFLAGS", rustFlags)
            environment("CARGO_TARGET_I686_LINUX_ANDROID_RUSTFLAGS", rustFlags)
        }
    }
}

val cargoNdk = tasks.register<CargoNdk>("cargoNdk") {
    abis.set(abiList)
    minSdk.set(24)
    repoRoot.set(repoRootDir)
    outDir.set(layout.buildDirectory.dir("rustJniLibs"))
    val rustCrates = listOf(
        "crates/media-android",
        "crates/media-aec",
        "crates/media-signal",
        "crates/media-base",
        "crates/media-rtp",
        "crates/media-protocol",
        "crates/media-codec-opus",
    )
    inputs.files(
        rustCrates.map { crateDir ->
            fileTree(repoRootDir.dir(crateDir)) {
                exclude("**/target/**")
            }
        },
        repoRootDir.file("Cargo.toml"),
        repoRootDir.file("Cargo.lock"),
    )
}

android {
    namespace = "io.getstream.piccolo"
    compileSdk = 36
    (findProperty("piccolo.ndkVersion") as String?)?.takeIf { it.isNotBlank() }?.let { ndkVersion = it }

    defaultConfig {
        minSdk = 24
        consumerProguardFiles("consumer-rules.pro")
        aarMetadata {
            minCompileSdk = 24
        }
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }

    publishing {
        singleVariant("release") {
            withSourcesJar()
        }
    }
}

androidComponents {
    onVariants { variant ->
        variant.sources.jniLibs?.addGeneratedSourceDirectory(cargoNdk, CargoNdk::outDir)
    }
}

publishing {
    publications {
        register<MavenPublication>("release") {
            groupId = "io.getstream.piccolo"
            artifactId = "piccolo"
            version = project.version.toString()
            afterEvaluate { from(components["release"]) }
            pom {
                name.set("PiccoloRTC")
                description.set("PiccoloRTC client for Android: QUIC / TLS-TCP / WSS signaling and media with plain libopus")
            }
        }
    }
    repositories {
        // `publishReleasePublicationToBuildRepository`: a file repository under build/
        // (checks the publication without touching ~/.m2).
        maven {
            name = "build"
            url = uri(layout.buildDirectory.dir("repo"))
        }
    }
}
