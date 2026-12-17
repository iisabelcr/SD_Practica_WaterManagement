param([Parameter(Mandatory=$true, ValueFromRemainingArguments=$true)][string[]]$servicios)

$env:COMPOSE_PROFILES = "operarios,estaciones,clima"   # Solo hace falta si mantienes los profiles
docker compose up -d @servicios

foreach ($s in $servicios) {
  # Todas las ventanas con attach, para poder escribir en los menus (salir sin pararlo: Ctrl+P y luego Ctrl+Q)
  $cmd = "docker compose attach $s"
  Start-Process powershell -WorkingDirectory $PWD -ArgumentList "-NoExit", "-Command", "`$env:COMPOSE_PROFILES='operarios,estaciones,clima'; `$Host.UI.RawUI.WindowTitle='$s'; $cmd"
}