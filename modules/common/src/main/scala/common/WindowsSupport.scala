// =====================================================================================================
// FICHIER : WindowsSupport.scala (module common)
// RÔLE    : vérifier au démarrage, sous Windows, que winutils.exe (Hadoop) est installé, pour afficher une
//           erreur claire au lieu de l'erreur obscure que Spark donnerait plus tard.
// UTILISÉ PAR : le Producer et le Consumer, tout au début de leur fonction main.
// =====================================================================================================

package common

import java.nio.file.{Files, Paths}

/** Vérifications propres à Windows.
  *
  * Sous Windows, Hadoop (utilisé par Spark pour écrire le checkpoint et les fichiers Parquet) a besoin de
  * %HADOOP_HOME%\bin\winutils.exe et hadoop.dll. Sans eux, l'erreur arrive tard et elle est obscure
  * ("HADOOP_HOME and hadoop.home.dir are unset", UnsatisfiedLinkError NativeIO$Windows...).
  * On vérifie donc au démarrage pour donner un message clair.
  */
object WindowsSupport {

  def isWindows: Boolean = System.getProperty("os.name", "").toLowerCase.contains("win")

  /** None si tout va bien (ou hors Windows), sinon le message d'erreur à afficher. */
  def hadoopHomeProblem(): Option[String] =
    if (!isWindows) None
    else {
      sys.props.get("hadoop.home.dir").orElse(sys.env.get("HADOOP_HOME")) match {
        case None =>
          Some("La variable d'environnement HADOOP_HOME n'est pas définie. Installez winutils.exe et hadoop.dll " +
            "(Hadoop 3.3.x) dans un dossier, ex. C:\\hadoop\\bin, puis définissez HADOOP_HOME=C:\\hadoop " +
            "et ajoutez %HADOOP_HOME%\\bin au PATH (voir README, section Windows).")
        case Some(home) =>
          val winutils = Paths.get(home, "bin", "winutils.exe")
          if (Files.isRegularFile(winutils)) None
          else Some(s"winutils.exe introuvable : $winutils (HADOOP_HOME=$home). Voir README, section Windows.")
      }
    }
}
