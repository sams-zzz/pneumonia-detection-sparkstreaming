name := "common"

libraryDependencies ++= Seq(
  "com.typesafe"   % "config"    % BuildSettings.typesafeConfig,
  "org.scalatest" %% "scalatest" % BuildSettings.scalaTestVersion % Test
)
