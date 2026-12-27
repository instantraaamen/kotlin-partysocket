plugins {
    alias(libs.plugins.kotlin.jvm)
    application
}

dependencies { implementation(project(":partysocket")) }

application { mainClass.set("MainKt") }
