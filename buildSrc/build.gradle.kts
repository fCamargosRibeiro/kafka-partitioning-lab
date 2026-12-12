plugins {
    `kotlin-dsl`
}

repositories {
    gradlePluginPortal()
}

// Só a lógica de build: o Kotlin embutido no Gradle ainda não gera bytecode para a JVM 25 e cai para a 24,
// então o Java do buildSrc acompanha. Os módulos do projeto continuam na toolchain 25.
java {
    targetCompatibility = JavaVersion.VERSION_24
}
