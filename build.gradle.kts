import org.gradle.api.file.DuplicatesStrategy
import org.gradle.language.jvm.tasks.ProcessResources
import java.time.Duration
import java.util.zip.ZipFile

plugins {
    java
}

repositories {
    mavenCentral()
    maven("https://repo.papermc.io/repository/maven-public/")
    // Velocity 3.5.0-SNAPSHOT + paper-api snapshots resolve from here. Note
    // this is a development snapshot; if you pin Velocity to a stable release
    // you can likely drop this repository.
    maven("https://oss.sonatype.org/content/repositories/snapshots/")
    maven("https://hub.spigotmc.org/nexus/content/repositories/snapshots/")
    // Sparrow 系列库（sparrow-nbt / sparrow-yaml）
    // 由 Xiao-MoMi 维护并发布到此仓库。
    maven("https://repo.momirealms.net/releases/")
}

group = property("group") as String
version = property("version") as String
val paperVersion: String = property("paper.version") as String
// Paper changed its Maven versioning scheme after Minecraft 1.21.11:
//   1.21.11 -> 1.21.11-R0.1-SNAPSHOT
//   26.2    -> 26.2.build.<n>-alpha
// Keep the property convenient for both schemes so CI can compile the same
// source against the oldest and newest supported APIs.
val paperApiVersion = if (paperVersion.startsWith("26.")) {
    paperVersion
} else {
    "$paperVersion-R0.1-SNAPSHOT"
}
val paperJavaVersion = if (paperVersion.startsWith("26.")) 25 else 21
val toolchainJavaVersion = maxOf(
    paperJavaVersion,
    JavaVersion.current().majorVersion.toInt()
)

// Gradle normally derives the consumer JVM attribute from --release (21),
// which correctly protects runtime dependencies but prevents a Java 25
// compiler from even reading Paper 26.2's Java 25 API artifact. For the 26.2
// compatibility compile only, select Java 25 API variants while javac still
// emits --release 21 plugin classes.
if (paperJavaVersion == 25) {
    listOf("compileClasspath", "testCompileClasspath", "testRuntimeClasspath")
        .forEach { configurationName ->
            configurations.named(configurationName) {
                attributes.attribute(
                    org.gradle.api.attributes.java.TargetJvmVersion.TARGET_JVM_VERSION_ATTRIBUTE,
                    paperJavaVersion
                )
            }
        }
}

// =============================================================================
// Dependencies
// =============================================================================
//
// Strategy:
//   - Sparrow-NBT / Sparrow-YAML (not on Maven Central) → implementation,
//     loaded at runtime by FastSyncPluginLoader.
//   - Self-contained Maven Central libs (HikariCP, LZ4, ZSTD, jOOQ)
//     → implementation for local tests; declared in plugin.yml `libraries:`
//     so Paper downloads them at startup instead of building a fat JAR.
//   - Complex Maven Central libs (Redisson, MySQL connector, reactive-streams)
//     → compileOnly for compilation; declared in plugin.yml `libraries:` so
//     Paper downloads them at startup. These have deep transitive chains
//     (netty / jackson / protobuf) that make shading + relocating risky.
//   - Paper API → compileOnly (provided by the server).
// =============================================================================
dependencies {
    // Compile-only: provided by Paper/Folia at runtime
    compileOnly("io.papermc.paper:paper-api:$paperApiVersion")

    // Velocity proxy API. Velocity publishes ONLY snapshot artifacts (no stable
    // releases) — 3.5.0-SNAPSHOT is the current version on PaperMC's Maven repo
    // and is the one shipped by the official Velocity download page. This is
    // compile-only: the proxy plugin is optional, and operators should test
    // against their production Velocity build. If API breaks occur, pin to a
    // specific build number (e.g. 3.5.0-SNAPSHOT-599).
    compileOnly("com.velocitypowered:velocity-api:3.5.0-SNAPSHOT")
    compileOnly("org.slf4j:slf4j-api:2.0.18")
    // Netty BOM must be declared with platform(...) so Gradle treats it as a
    // BOM (dependency constraints) rather than a regular dependency. Without
    // platform(), the BOM artifact itself gets added to the classpath as a
    // no-op jar, and version alignment of netty-* modules relies on the
    // explicit versions below rather than the BOM. Using platform() also
    // future-proofs: if we later drop the explicit versions, the BOM will
    // supply them correctly.
    compileOnly(platform("io.netty:netty-bom:4.2.15.Final"))
    compileOnly("io.netty:netty-transport:4.2.15.Final")
    compileOnly("io.netty:netty-buffer:4.2.15.Final")
    compileOnly("io.netty:netty-codec:4.2.15.Final")
    compileOnly("io.netty:netty-codec-http:4.2.15.Final")
    compileOnly("io.netty:netty-handler:4.2.15.Final")
    compileOnly("io.netty:netty-resolver:4.2.15.Final")

    // Self-contained runtime deps: implementation keeps local tests and
    // JavaExec probes representative. The published plugin remains a thin
    // JAR; Paper resolves these Maven Central libraries from plugin.yml.
    implementation("com.zaxxer:HikariCP:7.1.0")
    implementation("at.yawk.lz4:lz4-java:1.11.0")
    implementation("com.github.luben:zstd-jni:1.5.7-11")
    implementation("org.jooq:jooq:3.21.6")
    // jOOQ marks JAXB annotations as optional, but its public class files use
    // them. Keep the API on the compile classpath so clean -Xlint builds can
    // inspect those annotations without emitting missing-class warnings.
    compileOnly("jakarta.xml.bind:jakarta.xml.bind-api:4.0.5")
    // jOOQ 3.21 has a transitive dependency on io.r2dbc:r2dbc-spi (jOOQ's R2DBC
    // support). jOOQ's static initializer references io.r2dbc.spi.ConnectionFactory
    // even when only the JDBC DSL is used, so r2dbc-spi MUST be on the runtime
    // classpath. Paper loads it from plugin.yml libraries; keep the original
    // io.r2dbc.* package because jOOQ reflects over those literal names.
    implementation("io.r2dbc:r2dbc-spi:1.0.0.RELEASE")

    // Complex runtime deps with deep transitive chains (netty / jackson /
    // protobuf): kept as compileOnly and declared in plugin.yml `libraries:`
    // so Paper downloads them at startup. Shading + relocating these reliably
    // is high-risk (Redisson ↔ netty reflection, MySQL ↔ protobuf bloat), so
    // they stay on the libraries path for production safety.
    compileOnly("com.mysql:mysql-connector-j:9.7.0")
    // Redis coordination: Redisson replaces Lettuce + sparrow-redis-message-broker.
    // Provides RFencedLock, RTopic (Pub/Sub), RStream (Streams) in one library.
    compileOnly("org.redisson:redisson:4.6.1")
    compileOnly("org.reactivestreams:reactive-streams:1.0.4")

    // Sparrow libraries: loaded by FastSyncPluginLoader from Momirealms at
    // runtime because Paper's plugin.yml libraries only target Maven Central.
    // sparrow-redis-message-broker removed — replaced by Redisson.
    implementation("net.momirealms:sparrow-nbt:0.19.2")
    implementation("net.momirealms:sparrow-yaml:1.0.12")

    // Test
    testImplementation(platform("org.junit:junit-bom:6.1.1"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    // Gradle 9.x no longer auto-adds the JUnit Platform launcher.
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    // Testcontainers 2.0: artifact names prefixed with "testcontainers-"
    // (e.g. "mysql" → "testcontainers-mysql"), and package relocated
    // (org.testcontainers.containers.MySQLContainer → org.testcontainers.mysql.MySQLContainer).
    testImplementation(platform("org.testcontainers:testcontainers-bom:2.0.5"))
    testImplementation("org.testcontainers:testcontainers")
    testImplementation("org.testcontainers:testcontainers-mysql")
    testImplementation("org.testcontainers:testcontainers-junit-jupiter")
    testImplementation("org.slf4j:slf4j-simple:2.0.18")
    testImplementation("org.mockito:mockito-core:5.23.0")
    testImplementation("org.mockito:mockito-junit-jupiter:5.23.0")
    testImplementation("org.openjdk.jmh:jmh-core:1.37")
    testAnnotationProcessor("org.openjdk.jmh:jmh-generator-annprocess:1.37")
    // Paper API + Maven Central runtime deps needed at test runtime.
    testImplementation("io.papermc.paper:paper-api:$paperApiVersion")
    testImplementation("com.zaxxer:HikariCP:7.1.0")
    testImplementation("at.yawk.lz4:lz4-java:1.11.0")
    testImplementation("com.github.luben:zstd-jni:1.5.7-11")
    testImplementation("com.mysql:mysql-connector-j:9.7.0")
    testImplementation("org.redisson:redisson:4.6.1")
    testImplementation("org.jooq:jooq:3.21.6")
    testImplementation("org.reactivestreams:reactive-streams:1.0.4")
}

java {
    toolchain {
        // 26.2 API artifacts are Java 25 class files. The plugin itself still
        // targets Java 21 bytecode so one JAR runs on Paper 1.21.11 and 26.2.
        // Newer local JDKs are safe because javac still emits --release 21.
        languageVersion.set(JavaLanguageVersion.of(toolchainJavaVersion))
    }
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    options.release.set(21)
    options.compilerArgs.addAll(listOf(
        "-Xlint:all",
        "-Xlint:-serial",
        "-Xlint:-processing"
    ))
}

tasks.withType<Test>().configureEach {
    useJUnitPlatform()
    testLogging {
        events("passed", "skipped", "failed")
        showStandardStreams = true
    }
}

tasks.named<ProcessResources>("processResources") {
    filesMatching("plugin.yml") {
        expand("version" to project.version.toString())
    }
}

// Stress tests need Docker and several minutes, so keep them out of the
// default test task. The dedicated stressTest task below owns that package.
tasks.named<Test>("test") {
    filter {
        excludeTestsMatching("com.fastsync.stress.*")
    }
}

// Dedicated task to run only the stress tests (invoked by .github/workflows/stress.yml).
val stressTest = tasks.register<Test>("stressTest") {
    group = "verification"
    description = "Runs the @Tag(\"stress\") tests (requires Docker)."
    testClassesDirs = sourceSets["test"].output.classesDirs
    classpath = sourceSets["test"].runtimeClasspath
    filter {
        includeTestsMatching("com.fastsync.stress.*")
    }
    // Stress tests are slow + need Docker; give them room.
    timeout.set(Duration.ofMinutes(30))
    testLogging {
        events("passed", "skipped", "failed")
        showStandardStreams = true
    }
}

// =============================================================================
// Task groups: ci / build / test
// =============================================================================

tasks.named("build") {
    group = "build"
    description = "Compiles, tests, and assembles both Paper/Folia and Velocity JARs."
}

val ci = tasks.register("ci") {
    group = "ci"
    description = "Full CI pipeline: build, package, and test."
    // Java's build lifecycle already depends on both assemble and check. Do not
    // add clean as a sibling dependency: with org.gradle.parallel=true Gradle
    // may delete class outputs while compile/test tasks are reading them.
    // Call `./gradlew clean ci` when an explicitly clean local build is needed.
    dependsOn("build")
}

val testGroup = tasks.register("testGroup") {
    group = "test"
    description = "Runs unit and integration tests (alias for the standard 'test' task)."
    dependsOn("test")
}

// =============================================================================
// Velocity proxy module (custom source set + jar task)
// =============================================================================
sourceSets {
    create("velocity") {
        java {
            srcDir("src/velocity/java")
        }
        resources {
            srcDir("src/velocity/resources")
        }
        compileClasspath += sourceSets["main"].output
        runtimeClasspath += sourceSets["main"].output
    }
}

tasks.named<Copy>("processVelocityResources") {
    exclude("plugin.yml")
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE
}

val velocityOnly = configurations.create("velocityOnly")
dependencies {
    add("velocityOnly", "com.velocitypowered:velocity-api:3.5.0-SNAPSHOT")
    add("velocityOnly", "org.slf4j:slf4j-api:2.0.18")
    // Adventure exposes JetBrains annotations in its public API but does not
    // publish them transitively for this custom compile-only configuration.
    add("velocityOnly", "org.jetbrains:annotations:26.1.0")
    // Netty BOM as platform (see main dependencies block for rationale)
    add("velocityOnly", platform("io.netty:netty-bom:4.2.15.Final"))
    add("velocityOnly", "io.netty:netty-transport:4.2.15.Final")
    add("velocityOnly", "io.netty:netty-buffer:4.2.15.Final")
    add("velocityOnly", "io.netty:netty-codec:4.2.15.Final")
    add("velocityOnly", "io.netty:netty-codec-http:4.2.15.Final")
    add("velocityOnly", "io.netty:netty-handler:4.2.15.Final")
    add("velocityOnly", "io.netty:netty-resolver:4.2.15.Final")
    // SnakeYAML for proxy-config.yml parsing (Velocity bundles it at runtime)
    add("velocityOnly", "org.yaml:snakeyaml:2.6")
}
sourceSets["velocity"].compileClasspath += velocityOnly

// Let the standard JUnit suite exercise protocol/config code from the custom
// Velocity source set. Without this bridge, proxy behavior compiled but had no
// executable regression tests at all.
sourceSets["test"].compileClasspath += sourceSets["velocity"].output + velocityOnly
sourceSets["test"].runtimeClasspath += sourceSets["velocity"].output + velocityOnly
tasks.named<JavaCompile>("compileTestJava") {
    dependsOn("velocityClasses")
}

val velocityJar = tasks.register<Jar>("velocityJar") {
    group = "build"
    description = "Packages the Velocity proxy plugin JAR."
    archiveBaseName.set("FastSync-Proxy")
    archiveVersion.set(version.toString())
    from(sourceSets["velocity"].output)
    // The binary preload protocol is shared with the backend without shading
    // the rest of the backend implementation into the thin proxy artifact.
    from(sourceSets["main"].output) {
        include("com/fastsync/preload/PreloadProtocol*.class")
    }
    manifest {
        attributes(
            "Main-Class" to "com.fastsync.velocity.FastSyncProxy",
            "Implementation-Title" to "FastSync Proxy",
            "Implementation-Version" to project.version.toString()
        )
    }
}

// =============================================================================
// BungeeCord proxy adapter (reuses the audited WebSocket transaction core)
// =============================================================================
sourceSets {
    create("bungee") {
        java {
            srcDir("src/bungee/java")
        }
        resources {
            srcDir("src/bungee/resources")
        }
        compileClasspath += sourceSets["main"].output + sourceSets["velocity"].output
        runtimeClasspath += sourceSets["main"].output + sourceSets["velocity"].output
    }
}

val bungeeOnly = configurations.create("bungeeOnly")
dependencies {
    add("bungeeOnly", "net.md-5:bungeecord-api:26.1-R0.1-SNAPSHOT")
    add("bungeeOnly", "org.slf4j:slf4j-api:2.0.18")
    add("bungeeOnly", "org.yaml:snakeyaml:2.6")
    add("bungeeOnly", platform("io.netty:netty-bom:4.2.15.Final"))
    add("bungeeOnly", "io.netty:netty-transport:4.2.15.Final")
    add("bungeeOnly", "io.netty:netty-buffer:4.2.15.Final")
    add("bungeeOnly", "io.netty:netty-codec:4.2.15.Final")
    add("bungeeOnly", "io.netty:netty-codec-http:4.2.15.Final")
    add("bungeeOnly", "io.netty:netty-handler:4.2.15.Final")
}
sourceSets["bungee"].compileClasspath += bungeeOnly

tasks.named<JavaCompile>("compileBungeeJava") {
    dependsOn("velocityClasses")
}

tasks.named<ProcessResources>("processBungeeResources") {
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE
    filesMatching("bungee.yml") {
        expand("version" to project.version.toString())
    }
}

val bungeeJar = tasks.register<Jar>("bungeeJar") {
    group = "build"
    description = "Packages the BungeeCord preload proxy plugin JAR."
    archiveBaseName.set("FastSync-Bungee")
    archiveVersion.set(version.toString())
    from(sourceSets["bungee"].output)
    from(sourceSets["velocity"].output) {
        include("com/fastsync/velocity/ProxyConfig*.class")
        include("com/fastsync/velocity/PreloadWebSocketServer*.class")
        include("com/fastsync/velocity/ProxyPreloadCoordinator*.class")
        include("proxy-config.yml")
    }
    from(sourceSets["main"].output) {
        include("com/fastsync/preload/PreloadProtocol*.class")
    }
    manifest {
        attributes(
            "Implementation-Title" to "FastSync Bungee",
            "Implementation-Version" to project.version.toString()
        )
    }
}

// =============================================================================
// Main JAR: Paper/Folia backend plugin (thin jar)
// =============================================================================
// Runtime libraries are intentionally not packaged into this artifact.
// Maven Central dependencies are listed in plugin.yml `libraries:` and
// Sparrow is resolved by FastSyncPluginLoader from Momirealms. The manifest
// declares `paperweight-mappings-namespace: mojang` so Paper skips its
// PluginRemapper.
tasks.named<Jar>("jar") {
    group = "build"
    description = "Packages the Paper/Folia backend plugin thin JAR."
    archiveBaseName.set("FastSync")
    archiveVersion.set(version.toString())
    archiveClassifier.set("")

    duplicatesStrategy = DuplicatesStrategy.EXCLUDE

    manifest {
        attributes(
            "Implementation-Title" to "FastSync",
            "Implementation-Version" to project.version.toString(),
            "paperweight-mappings-namespace" to "mojang"
        )
    }
}

tasks.named("assemble") {
    dependsOn("jar", velocityJar, "bungeeJar")
}

val verifyPluginRuntime = tasks.register<JavaExec>("verifyPluginRuntime") {
    group = "verification"
    description = "Loads the thin plugin JAR with runtime libraries and exercises JNI-backed ZSTD."
    dependsOn("jar", "testClasses")
    classpath = files(tasks.named<Jar>("jar").flatMap { it.archiveFile }) +
        sourceSets["test"].output +
        configurations.runtimeClasspath.get()
    mainClass.set("com.fastsync.serialization.RuntimeClasspathProbe")
}

val verifyPluginMetadata = tasks.register("verifyPluginMetadata") {
    group = "verification"
    description = "Verifies that plugin.yml in the final JAR contains resolved metadata."
    dependsOn("jar")
    val pluginArchive = tasks.named<Jar>("jar").flatMap { it.archiveFile }
    inputs.file(pluginArchive)
    doLast {
        val pluginYml = ZipFile(pluginArchive.get().asFile).use { zip ->
            val entry = checkNotNull(zip.getEntry("plugin.yml")) {
                "Final plugin JAR does not contain plugin.yml"
            }
            zip.getInputStream(entry).bufferedReader().use { it.readText() }
        }
        check("version: '${project.version}'" in pluginYml) {
            "plugin.yml does not contain resolved project version ${project.version}"
        }
        check("\${" !in pluginYml) {
            "plugin.yml still contains an unresolved template placeholder"
        }
        check("paper-plugin-loader: com.fastsync.FastSyncPluginLoader" in pluginYml) {
            "plugin.yml does not declare the runtime dependency loader"
        }
    }
}

val verifyJava21Bytecode = tasks.register("verifyJava21Bytecode") {
    group = "verification"
    description = "Verifies FastSync remains Java 21 bytecode under every API toolchain."
    dependsOn("classes")
    val classFile = layout.buildDirectory.file(
        "classes/java/main/com/fastsync/FastSync.class")
    inputs.file(classFile)
    doLast {
        val bytes = classFile.get().asFile.readBytes()
        check(bytes.size >= 8) { "FastSync.class is truncated" }
        val major = ((bytes[6].toInt() and 0xff) shl 8) or
            (bytes[7].toInt() and 0xff)
        check(major == 65) {
            "FastSync.class major version is $major; expected 65 (Java 21)"
        }
    }
}

val verifyProxyArtifacts = tasks.register("verifyProxyArtifacts") {
    group = "verification"
    description = "Verifies thin Velocity/Bungee artifacts and preload metadata."
    dependsOn(velocityJar, bungeeJar)
    val velocityArchive = velocityJar.flatMap { it.archiveFile }
    val bungeeArchive = bungeeJar.flatMap { it.archiveFile }
    inputs.files(velocityArchive, bungeeArchive)
    doLast {
        fun verifyThinProxy(file: java.io.File, metadata: String) {
            check(file.length() < 1_000_000L) {
                "Proxy artifact ${file.name} is unexpectedly large; dependencies may have been bundled"
            }
            ZipFile(file).use { zip ->
                check(zip.getEntry(metadata) != null) { "${file.name} is missing $metadata" }
                check(zip.getEntry("com/fastsync/preload/PreloadProtocol.class") != null) {
                    "${file.name} is missing the shared preload protocol"
                }
                check(zip.entries().asSequence().none { it.name.startsWith("io/netty/") }) {
                    "${file.name} contains bundled Netty classes"
                }
                val metadataText = zip.getInputStream(zip.getEntry(metadata))
                    .bufferedReader().use { it.readText() }
                check(!metadataText.contains("$" + "{")) {
                    "$metadata still contains a template placeholder"
                }
            }
        }
        verifyThinProxy(velocityArchive.get().asFile, "velocity-plugin.json")
        verifyThinProxy(bungeeArchive.get().asFile, "bungee.yml")
    }
}

val verifyWaterfallCompatibility = tasks.register("verifyWaterfallCompatibility") {
    group = "verification"
    description = "Verifies the Bungee adapter is safe to load on Waterfall's drop-in Bungee API."
    dependsOn(bungeeJar)
    val archive = bungeeJar.flatMap { it.archiveFile }
    inputs.file(archive)
    doLast {
        ZipFile(archive.get().asFile).use { zip ->
            val metadata = checkNotNull(zip.getEntry("bungee.yml")) {
                "Bungee/Waterfall artifact is missing bungee.yml"
            }
            val metadataText = zip.getInputStream(metadata)
                .bufferedReader().use { it.readText() }
            check("main: com.fastsync.bungee.FastSyncBungee" in metadataText) {
                "Bungee/Waterfall artifact has the wrong plugin entry point"
            }
            val velocityLinks = zip.entries().asSequence()
                .filter { it.name.endsWith(".class") }
                .filter { entry ->
                    val constants = zip.getInputStream(entry).use { it.readBytes() }
                        .toString(Charsets.ISO_8859_1)
                    "com/velocitypowered/" in constants
                }
                .map { it.name }
                .toList()
            check(velocityLinks.isEmpty()) {
                "Bungee/Waterfall artifact links Velocity-only API classes: $velocityLinks"
            }
        }
    }
}

tasks.named("check") {
    dependsOn("test", verifyPluginRuntime, verifyPluginMetadata,
        verifyJava21Bytecode, verifyProxyArtifacts, verifyWaterfallCompatibility)
}

val jmhBenchmark = tasks.register<JavaExec>("jmhBenchmark") {
    group = "verification"
    description = "Runs the focused JMH hot-path benchmark suite."
    dependsOn("testClasses")
    classpath = sourceSets["test"].runtimeClasspath
    mainClass.set("com.fastsync.benchmark.BenchmarkRunner")
    providers.gradleProperty("jmh.include").orNull?.let { args(it) }
}
