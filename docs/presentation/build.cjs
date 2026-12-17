const pptxgen = require('pptxgenjs');
const fs = require('fs');
const path = require('path');
const pptx = new pptxgen();
pptx.layout = 'LAYOUT_WIDE';
pptx.author = 'Équipe AtmosIQ';
pptx.subject = 'Réseau de capteurs, ingestion, stockage, qualité et analyse';
pptx.title = 'AtmosIQ — De la mesure des capteurs à l’analyse météorologique';
pptx.company = 'AtmosIQ';
pptx.lang = 'fr-FR';
pptx.theme = {headFontFace:'Aptos Display',bodyFontFace:'Aptos',lang:'fr-FR'};
const C = {navy:'071B33',panel:'102C46',white:'F6F8FC',muted:'A9BDCD',cyan:'31C6D4',bronze:'D69A63',silver:'8EC8F2',gold:'F2C85C',red:'F19591'};
const S = pptx.ShapeType;
const root = path.resolve(__dirname,'../..');
const content = JSON.parse(fs.readFileSync(path.join(__dirname,'content.json'),'utf8'));
const notes = [
  'Présenter les cinq membres en remplaçant les libellés par vos noms. Annoncer le fil conducteur : suivre une mesure depuis sa production jusqu’à sa restitution. Durée totale visée : 15 à 20 minutes.',
  'Expliquer le problème avant de citer les technologies. Un grand volume de mesures ne suffit pas : la date, l’identifiant et les valeurs doivent être interprétables. Les alertes de qualité aident à examiner les capteurs suspects.',
  'Répartir la parole entre les cinq membres. Les flèches représentent l’architecture cible. Le stockage batch Intel a été vérifié séparément ; toute cette chaîne n’a pas été validée sur le dataset complet. Les branches utilisées n’ont pas de préfixe feature/.',
  'Intel Berkeley est un jeu de capteurs de laboratoire et non un réseau extérieur de prévision météorologique. Distinguer les 2 313 682 lignes source des 2 313 156 mesures interprétables. Le lecteur accepte aussi NOAA, mais aucun traitement NOAA complet n’est revendiqué ici.',
  'Membre 1 : montrer qu’un même contrat JSON relie les sources. ts conserve la date de mesure et ingest_ts indique le moment de publication. MQTT utilise le topic meteo/stations/<station_id> avec QoS 1. Le mode synthétique peut injecter des anomalies ; ce mode est distinct des données réelles Intel.',
  'Membre 2 : la passerelle se contente de contrôler le JSON et l’identifiant, puis transmet les octets au producteur Kafka. La clé est la station. Le consommateur de stockage archive avant son commit Kafka ; un rejeu du même topic/partition/offset utilise la même clé d’objet.',
  'Membre 3 : MinIO stocke les objets, Spark calcule et Hudi gère les tables et les upserts. Les bornes −40 à 60 °C et 0 à 100 % sont les règles actuelles du projet. Le batch Intel importe le fichier directement dans Bronze ; le flux Kafka constitue une autre entrée.',
  'Présenter les compteurs du rapport réel : 2 313 156 = 1 903 158 + 409 998. Il y a 526 lignes non interprétables, conservées dans la source. Les 58 identifiants Gold ne correspondent pas à 58 capteurs confirmés : cinq sont absents du référentiel de 54 identifiants. Les doublons station/horodatage sont nuls dans cette exécution. Le compteur Objects de MinIO désigne des fichiers, pas des lignes.',
  'Membre 4 : séparer qualité et anomalie temporelle. Le code signale les types invalides, données absentes, valeurs hors limites, doublons, sauts et séries figées. Une anomalie signale une suspicion et ne constitue pas à elle seule un diagnostic matériel.',
  'Membre 4 : le modèle prédit la prochaine température observée par station, pas une échéance météorologique fixe. Il utilise une régression linéaire et un découpage chronologique. La baseline reprend la température courante. Le code exige au moins dix exemples exploitables par défaut et contrôle les tailles train/test. Les anciens chiffres de démonstration sur quatre mesures ne sont pas une évaluation robuste du code actuel.',
  'Membre 5 : le DAG actuel contient sept tâches Bash, une planification quotidienne et une relance automatique. Il cible bronze/meteo/ alors que le batch complet utilise datasets/intel-berkeley/. La tâche de prévision peut ignorer une erreur ; un DAG vert ne garantit donc pas qu’un modèle a été entraîné. La capture est un résultat de démonstration du dépôt.',
  'Membre 5 : expliquer le rôle de PostgreSQL entre Spark et Grafana. La capture du dépôt contient trois stations et quatre mesures de démonstration. Ne pas la présenter comme une visualisation du traitement des 2,3 millions de mesures. La carte et les prévisions restent tributaires des coordonnées et des sorties réellement disponibles.',
  'Démonstration courte : ouvrir MinIO, puis les exports CSV/JSON, puis lancer .\\data-storage\\storage.ps1 results. Montrer la somme des comptes Gold égale au total Silver. Huit tests unitaires du stockage passent ; des vérifications séparées MinIO/Spark/Hudi et Kafka ont aussi été effectuées. Il ne s’agit pas d’un test de bout en bout de toute l’équipe sur le dataset complet.',
  'Présenter ces travaux comme la prochaine étape technique : aligner les chemins Airflow, charger les résultats Intel dans PostgreSQL, puis vérifier la restitution Grafana. Examiner les rejets avant de modifier les seuils. Évaluer la prévision sur un jeu temporel assez grand. Automatiser et observer le pipeline complet.',
  'Conclure avec les trois objectifs : centraliser, fiabiliser, exploiter. Souligner le partage des responsabilités et le résultat de stockage vérifié. Inviter le jury à poser des questions et préparer une démonstration du CSV, du rapport et de MinIO.'
];
function rect(sl,x,y,w,h,color,r=0){sl.addShape(r?S.roundRect:S.rect,{x,y,w,h,rectRadius:r,fill:{color},line:{color,transparency:100},radius:r});}
function text(sl,t,x,y,w,h,size=20,color=C.white,extra={}){sl.addText(t,{x,y,w,h,fontFace:'Aptos',fontSize:size,color,margin:0,breakLine:false,...extra,valign:extra.vertAlign||'mid'});}
function label(sl,t,x,y,w=3,color=C.cyan){text(sl,t.toUpperCase(),x,y,w,.25,10,color,{bold:true,charSpacing:2});}
function base(i,title,kicker='AtmosIQ · réseau de stations météo'){
  const sl=pptx.addSlide();sl.background={color:C.navy};
  rect(sl,0,0,.11,7.5,C.cyan);label(sl,kicker,.55,.35,12);
  text(sl,title,.55,.88,12.1,.8,30,C.white,{bold:true});
  rect(sl,.55,6.99,12.2,.012,'284157');text(sl,'AtmosIQ  /  Équipe projet',.55,7.13,9,.15,9,C.muted);
  text(sl,String(i+1).padStart(2,'0')+' / 15',11.7,7.1,1,.2,10,C.muted,{align:'right'});
  sl.addNotes(notes[i]+'\n\nSources : code du dépôt AtmosIQ, '+['README.md','ingestion/mqtt/simulator.py et replay.py','ingestion/bridge.py','data-storage/results/processing_report.json','data_processing/quality_and_processing.py et temperature_forecast.py','orchestration/dags/meteo_daily.py et captures docs/screenshots/'].join('; ')+'.\nDépôt : https://github.com/hassanouammou/AtmosIQ\nDonnées : https://db.csail.mit.edu/labdata/labdata.html ; https://www.ncei.noaa.gov/products/land-based-station/integrated-surface-database');
  return sl;
}
function card(sl,x,y,w,h,title,body,color=C.cyan){rect(sl,x,y,w,h,C.panel,0.15);rect(sl,x,y,.04,h,color);text(sl,title,x+.22,y+.2,w-.44,.45,21,color,{bold:true});text(sl,body,x+.22,y+.85,w-.44,h-1.03,18,C.white,{breakLine:false,vertAlign:'top',paraSpaceAfterPt:12});}
function lines(sl,arr,x,y,w,size=20,step=.64){arr.forEach((t,i)=>{rect(sl,x,y+i*step+.14,.06,.06,C.cyan);text(sl,t,x+.22,y+i*step,w-.22,step-.08,size,C.white,{vertAlign:'top'});});}
function image(sl,rel,x,y,w,h){const p=path.join(root,rel);const b=fs.readFileSync(p);const iw=b.readUInt32BE(16),ih=b.readUInt32BE(20);const scale=Math.min(w/iw,h/ih);const dw=iw*scale,dh=ih*scale;sl.addImage({path:p,x:x+(w-dw)/2,y:y+(h-dh)/2,w:dw,h:dh});}
function pill(sl,t,x,y,w,color=C.cyan){rect(sl,x,y,w,.38,color,.12);text(sl,t,x+.08,y+.06,w-.16,.23,11,C.navy,{bold:true,align:'center'});}
function arrow(sl,x,y,w=.45){text(sl,'→',x,y,w,.5,27,C.cyan,{align:'center'});}
// 01 — couverture
{
 const s=base(0,'','Soutenance · Environnement / IoT');
 text(s,'AtmosIQ',.7,1.55,9,1.15,66,C.white,{bold:true});
 text(s,'De la mesure des capteurs\nà l’analyse météorologique',.75,2.92,10.7,1.2,32,C.white,{bold:true});
 text(s,'Centraliser. Fiabiliser. Exploiter.',.78,4.48,10,.5,25,C.cyan);
 ['Membre 1 · Stations','Membre 2 · Ingestion','Membre 3 · Stockage','Membre 4 · Traitements','Membre 5 · Orchestration'].forEach((t,i)=>text(s,t,.8+(i%3)*4.05,5.55+Math.floor(i/3)*.5,3.9,.28,14,C.muted));
}
// 02 — problème
{
 const s=base(1,'Des mesures nombreuses, une confiance à construire');
 card(s,.6,2,3.9,3.45,'01 · Centraliser','Rassembler les flux de capteurs dans un stockage commun.');
 card(s,4.72,2,3.9,3.45,'02 · Fiabiliser','Identifier les données absentes, incohérentes ou figées.');
 card(s,8.84,2,3.9,3.45,'03 · Exploiter','Produire des synthèses, des indicateurs et des prévisions.');
 text(s,'Question : comment transformer un flux IoT en données utilisables ?',.7,5.9,12,.55,23,C.cyan,{bold:true});
}
// 03 — architecture
{
 const s=base(2,'Un pipeline partagé entre cinq membres');
 const labels=['Stations\nPython / MQTT','Ingestion\nMQTT → Kafka','Stockage\nMinIO / Hudi','Traitements\nSpark / MLlib','Restitution\nAirflow / Grafana'];
 labels.forEach((t,i)=>{const x=.6+i*2.55;rect(s,x,2.4,2.1,1.25,C.panel,.15);text(s,t,x+.1,2.55,1.9,.95,16,C.white,{bold:true,align:'center'});pill(s,'MEMBRE '+(i+1),x,1.88,2.1);if(i<4)arrow(s,x+2.12,2.74,.4);});
 text(s,'Branches de travail',.65,4.25,8,.4,21,C.white,{bold:true});
 text(s,'weather-simulation  ·  data-ingestion  ·  data-storage\ndata-processing  ·  orchestration-dashboard',.65,4.95,12,1,21,C.muted);
 text(s,'Architecture cible : les résultats batch et les démonstrations sont distingués.',.65,6.35,12,.32,15,C.cyan);
}
// 04 — sources
{
 const s=base(3,'Intel Berkeley : une source réelle, un périmètre précis','Membre 1 · données');
 text(s,'2 313 682',.65,2.15,7,1,54,C.cyan,{bold:true});text(s,'lignes dans le fichier source',.7,3.2,7,.5,25);
 lines(s,['Capteurs de laboratoire · 28 février au 5 avril 2004','Température, humidité, lumière, tension','2 313 156 mesures interprétables'],.7,4.15,8,19,.65);
 card(s,9,2.1,3.65,3.9,'Source du projet','data.txt.gz\n\nIntel Berkeley Lab\n\nLe lecteur prend aussi en charge NOAA ISD.',C.gold);
 text(s,'Le dataset sert à expérimenter l’architecture ; il ne valide pas une prévision météo locale.',.7,6.45,12,.3,14,C.muted);
}
// 05 — simulation
{
 const s=base(4,'Produire des messages avec un contrat commun','Membre 1 · stations & MQTT');
 card(s,.65,2,5.7,3.8,'Deux modes d’entrée','Rejeu Intel / NOAA\nSimulation synthétique avec anomalies\n\nPublication MQTT · QoS 1\nmeteo/stations/<station_id>');
 rect(s,6.7,2,5.95,3.8,C.panel,.15);
 text(s,'{\n  "station_id": "…",\n  "ts": "date de mesure UTC",\n  "ingest_ts": "date d’envoi UTC",\n  "temperature": …,\n  "humidity": …\n}',7,2.4,5.3,3,19,C.white,{fontFace:'Consolas',vertAlign:'top'});
 text(s,'Les champs absents de la source restent nuls.',.7,6.2,12,.4,21,C.cyan);
}
// 06 — ingestion
{
 const s=base(5,'Acheminer les mesures jusqu’au stockage','Membre 2 · ingestion Kafka');
 ['MQTT\nmeteo/#','Passerelle\nJSON + station_id','Kafka\ntopic meteo','Bronze\nmessage original'].forEach((t,i)=>{const x=.7+i*3.15;rect(s,x,2.45,2.7,1.4,C.panel,.15);text(s,t,x+.15,2.7,2.4,.85,21,C.white,{bold:true,align:'center'});if(i<3)arrow(s,x+2.73,2.9,.38);});
 lines(s,['Clé Kafka : identifiant de station','Le consommateur archive avant de valider l’offset','Une clé topic / partition / offset facilite la reprise'],.8,4.65,11.8,22,.65);
}
// 07 — stockage
{
 const s=base(6,'Conserver, valider, agréger','Membre 3 · Data Storage');
 card(s,.65,2,3.85,3.6,'Bronze','Source originale\nLots JSON\nManifeste SHA-256\n\nStockage MinIO',C.bronze);
 card(s,4.75,2,3.85,3.6,'Silver','Types et horodatage\nTempérature : −40 à 60 °C\nHumidité : 0 à 100 %\n\nTable Spark + Hudi',C.silver);
 card(s,8.85,2,3.85,3.6,'Gold','Moyennes par identifiant\nNombre de mesures\nExports CSV et JSON\n\nTable Spark + Hudi',C.gold);
 text(s,'Entrées : flux Kafka ou import batch direct du dataset.',.7,6.15,12,.5,23,C.cyan,{bold:true});
}
// 08 — résultats réels
{
 const s=base(7,'Plus de 2,3 millions de mesures archivées','Membre 3 · exécution complète vérifiée');
 [['2 313 156','BRONZE',C.bronze],['1 903 158','SILVER',C.silver],['58','IDENTIFIANTS GOLD',C.gold]].forEach((a,i)=>{const x=.7+i*4.2;rect(s,x,1.9,3.95,1.2,C.panel,.15);text(s,a[0],x+.2,2.05,3.55,.5,31,a[2],{bold:true});label(s,a[1],x+.2,2.68,3.5,a[2]);});
 image(s,'data-storage/docs/screenshots/bronze-dataset.png',.7,3.4,7.3,3.1);
 lines(s,['232 lots JSON','409 998 mesures rejetées','526 lignes illisibles archivées','5 identifiants hors référentiel','0 doublon station / horodatage'],8.35,3.5,4.35,17,.51);
 text(s,'Batch direct vers MinIO · 58 identifiants ≠ 58 capteurs confirmés.',.75,6.55,12,.23,13,C.muted);
}
// 09 — qualité
{
 const s=base(8,'Repérer les mesures et les capteurs suspects','Membre 4 · Spark SQL');
 card(s,.7,2,5.9,3.95,'Qualité des données','Champs obligatoires et types\nDates interprétables\nBornes physiques\nDoublons station / horodatage');
 card(s,6.85,2,5.8,3.95,'Anomalies temporelles','Sauts de température\nValeurs figées sur plusieurs mesures\nIndicateurs explicites d’anomalie\nStatistiques pour l’analyse',C.gold);
 text(s,'Une anomalie déclenche une investigation ; elle ne prouve pas une panne.',.75,6.3,12,.4,19,C.muted);
}
// 10 — prévision
{
 const s=base(9,'Prévoir la prochaine température observée','Membre 4 · Spark MLlib');
 card(s,.7,2,3.8,3.8,'Variables','Température\nHumidité\nHeure cyclique\nStation encodée');
 card(s,4.75,2,3.8,3.8,'Modèle','Régression linéaire\n\nCible : observation suivante\n\nDécoupage chronologique');
 card(s,8.8,2,3.8,3.8,'Évaluation','MAE · RMSE · R²\n\nBaseline de persistance\n\nHistorique suffisant requis',C.gold);
 text(s,'Prochaine étape : une évaluation robuste sur le dataset complet.',.75,6.25,12,.45,22,C.cyan,{bold:true});
}
// 11 — Airflow
{
 const s=base(10,'Automatiser les étapes avec un DAG quotidien','Membre 5 · Airflow');
 image(s,'docs/screenshots/airflow_dag_graph.png',.7,2,8,4.45);
 lines(s,['Bronze → Silver → Gold','Qualité et prévision','Chargement PostgreSQL','Création des vues'],9,2.2,3.65,19,.7);
 text(s,'À aligner : le DAG cible meteo/ ; le batch Intel utilise datasets/intel-berkeley/.',.75,6.55,12,.25,14,C.gold);
}
// 12 — Grafana
{
 const s=base(11,'Donner une lecture commune des résultats','Membre 5 · PostgreSQL & Grafana');
 image(s,'docs/screenshots/grafana_dashboard_top.png',.7,1.95,8.55,4.6);
 text(s,'3 stations\n4 mesures',9.55,2.35,3.1,1.4,31,C.cyan,{bold:true});
 text(s,'Démonstration du dépôt',9.55,4.02,3,.75,21,C.white,{bold:true});
 text(s,'Le dashboard illustré ne restitue pas encore le dataset Intel complet.',9.55,5,3,1.2,18,C.muted,{vertAlign:'top'});
}
// 13 — preuves
{
 const s=base(12,'Des résultats vérifiables');
 image(s,'data-storage/docs/screenshots/gold-reports.png',.7,2,7.65,4.05);
 lines(s,['Statistiques par identifiant : CSV','Origine et compteurs : JSON','Total Gold = nombre de mesures Silver','8 tests unitaires stockage validés','Vérifications Spark/Hudi et Kafka'],8.65,2.2,4,18,.7);
 rect(s,.75,6.25,11.9,.42,C.panel,.08);text(s,'.\\data-storage\\storage.ps1 results',.95,6.29,11.5,.34,17,C.cyan,{fontFace:'Consolas'});
}
// 14 — perspectives
{
 const s=base(13,'Passer des modules validés à une chaîne intégrée');
 const items=[['01','Aligner les chemins','Brancher le dataset complet sur Airflow et PostgreSQL.'],['02','Évaluer les prévisions','Mesurer les performances sur un test chronologique suffisant.'],['03','Expliquer les rejets','Examiner les valeurs invalides et les identifiants sans référence.'],['04','Observer le pipeline','Surveiller les services et reproduire une exécution de bout en bout.']];
 items.forEach((a,i)=>{const y=1.95+i*1.13;pill(s,a[0],.75,y+.08,.6);text(s,a[1],1.6,y,10.8,.4,23,C.white,{bold:true});text(s,a[2],1.6,y+.48,10.8,.45,19,C.muted);});
}
// 15 — conclusion
{
 const s=base(14,'','AtmosIQ · conclusion');
 text(s,'Centraliser.\nFiabiliser.\nExploiter.',.8,1.4,8.8,2.8,49,C.white,{bold:true});
 text(s,'5 membres · 1 architecture\nPlus de 2,3 millions de mesures archivées',.85,4.7,11.7,1,25,C.cyan,{bold:true});
 text(s,'Merci. Vos questions ?',.85,6.1,11.8,.6,29,C.white,{bold:true});
}
const oral = ['# AtmosIQ — notes des intervenants','', 'Présentation de 15 diapositives · durée indicative : 15 à 20 minutes.', '', 'Remplacer Membre 1 à Membre 5 par les noms de votre équipe.', ''];
notes.forEach((note,i)=>oral.push(`## ${i+1}. ${content[i].title}`,'',note,''));
oral.push('## Sources','','- Code : https://github.com/hassanouammou/AtmosIQ','- Rapport : ../../data-storage/results/processing_report.json','- Intel Berkeley : https://db.csail.mit.edu/labdata/labdata.html','- NOAA ISD : https://www.ncei.noaa.gov/products/land-based-station/integrated-surface-database','');
fs.writeFileSync(path.join(__dirname,'notes-orales.md'),oral.join('\n'));
pptx.writeFile({fileName:path.join(__dirname,'AtmosIQ-equipe.pptx')});
