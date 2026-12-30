scalaVersion := "3.10.1"

name := "hello-zio-bedrock"

libraryDependencies += "com.jamesward" %% "zio-bedrock" % "0.2.2"

fork := true

scalacOptions ++= Seq(
  "-language:strictEquality",
  "-deprecation",
  "-Werror",
)
