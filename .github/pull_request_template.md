## Qué cambia y por qué

<!-- Dos a cuatro frases. Enlaza el ADR si la PR toma una decisión con alternativas. -->

## Tipo de cambio

- [ ] feat
- [ ] fix
- [ ] refactor
- [ ] test
- [ ] docs
- [ ] ci / build
- [ ] chore

## Cómo se ha probado

- [ ] `make ci` en local: lint, tipos, tests con cobertura ≥ 85 % y auditoría
- [ ] `make test-integration` en local si toca `src/`, `deploy/` o `compose*.yaml` (necesita Docker)
- [ ] Otras comprobaciones (smoke, e2e, caos, perf):

## Checklist

- [ ] Tests nuevos o actualizados para cada comportamiento cambiado
- [ ] Documentación al día: README, `docs/` y ADR si procede
- [ ] Entrada en `CHANGELOG.md` bajo `[Unreleased]`
- [ ] Sin secretos ni datos personales reales en el diff
