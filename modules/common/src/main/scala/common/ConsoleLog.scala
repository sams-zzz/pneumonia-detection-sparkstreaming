// =====================================================================================================
// FICHIER : ConsoleLog.scala (module common)
// RÔLE    : afficher des messages lisibles dans le terminal, préfixés par l'heure et le nom du composant,
//           par ex. "14:02:11 [consumer] INFO  En écoute sur ...".
// UTILISÉ PAR : le Producer et le Consumer.
// =====================================================================================================

package common

import java.time.LocalTime
import java.time.format.DateTimeFormatter

/** Logs lisibles en console, préfixés par l'heure et le composant ; les erreurs vont sur stderr. */
final class ConsoleLog(component: String) {
  private val fmt = DateTimeFormatter.ofPattern("HH:mm:ss")

  private def prefix(level: String) = s"${LocalTime.now().format(fmt)} [$component] $level"

  def info(msg: String): Unit  = println(s"${prefix("INFO ")} $msg")
  def warn(msg: String): Unit  = println(s"${prefix("WARN ")} $msg")
  def error(msg: String): Unit = Console.err.println(s"${prefix("ERROR")} $msg")
}
