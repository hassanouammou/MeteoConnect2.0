# Présentation de l’équipe AtmosIQ

Présentation en français, 15 diapositives au format 16:9, pour environ 15 à 20 minutes.

- [PowerPoint modifiable](AtmosIQ-equipe.pptx)
- [Version Canva modifiable](https://canva.link/qvf9rhek1wkd8oy)
- [Aperçu PDF](AtmosIQ-equipe.pdf)
- [Notes pour les intervenants](notes-orales.md), également intégrées dans PowerPoint.

Les noms des membres n’étant pas fournis, remplacer « Membre 1 » à « Membre 5 »
sur la couverture et dans les mentions d’intervenants.

| Intervenant | Partie | Diapositives principales |
|---|---|---|
| Membre 1 | Données, stations, Python et MQTT | 4–5 |
| Membre 2 | Passerelle MQTT et Kafka | 6 |
| Membre 3 | MinIO, Spark et Apache Hudi | 7–8 |
| Membre 4 | Qualité et prévision MLlib | 9–10 |
| Membre 5 | Airflow, PostgreSQL et Grafana | 11–12 |

Les diapositives 1–3 et 13–15 introduisent le projet, la démonstration et la conclusion.
Répartir ces interventions selon les préférences de l’équipe.

Les résultats du batch Intel complet sont distingués des captures de démonstration
Airflow/Grafana. Les prévisions ne sont pas présentées comme évaluées sur le dataset
complet. Les captures proviennent du dépôt et les compteurs du rapport de traitement.

## Modifier ou reconstruire le PowerPoint

Les textes et les schémas sont modifiables dans PowerPoint. Les captures restent
des images. Les sources de génération sont `build.cjs` et `content.json`.
Les textes des diapositives PowerPoint et les notes sont définis dans `build.cjs` ;
`content.json` contient le plan utilisé pour la version Canva.

Pour reconstruire depuis ce dossier avec Node.js :

```powershell
npm install
npm run build
```

Le PDF est exporté depuis PowerPoint après génération. Si vous reconstruisez le
PPTX, exporter de nouveau le PDF depuis PowerPoint pour conserver les deux versions
à jour.
