/* =========================================================================
   Interface : chaque fonction appelle une route du backend Spark (/api/...)
   et dessine le résultat. Aucune donnée n'est écrite en dur ici.
   ========================================================================= */

const api = (route, options) => fetch(route, options).then(r => {
  if (!r.ok) throw new Error(route + " : " + r.status);
  return r.json();
});
const nombre = n => Number(n).toLocaleString("fr-FR");
const pct = x => (x * 100).toFixed(1) + " %";
const $ = id => document.getElementById(id);
const COULEURS = ["#4f8cff", "#34d399", "#fb923c", "#a78bfa", "#f87171", "#facc15"];

/* ---------------- Infobulle commune ---------------- */
const bulle = $("infobulle");
function infobulle(el, texte) {
  el.addEventListener("mousemove", e => {
    bulle.innerHTML = texte; bulle.style.opacity = 1;
    bulle.style.left = e.clientX + 14 + "px"; bulle.style.top = e.clientY - 10 + "px";
  });
  el.addEventListener("mouseleave", () => (bulle.style.opacity = 0));
}

/* ---------------- Navigation entre les pages ---------------- */
const chargees = {};
function ouvrir(page) {
  document.querySelectorAll(".page").forEach(p => p.classList.toggle("actif", p.id === "page-" + page));
  document.querySelectorAll("[data-page]").forEach(b => b.classList.toggle("actif", b.dataset.page === page));
  if (!chargees[page]) { chargees[page] = true; CHARGEURS[page](); }
}
document.querySelectorAll("[data-page]").forEach(b => b.addEventListener("click", () => ouvrir(b.dataset.page)));
$("btn-rafraichir").addEventListener("click", () => { chargerFlux(); });

/* ---------------- Petits composants graphiques ---------------- */
function sparkline(valeurs, couleur) {
  const max = Math.max(...valeurs), min = Math.min(...valeurs), l = 100, h = 40;
  const pts = valeurs.map((v, i) => [i / (valeurs.length - 1) * l, h - (v - min) / (max - min || 1) * (h - 6) - 3]);
  const d = pts.map((p, i) => (i ? "L" : "M") + p[0].toFixed(1) + " " + p[1].toFixed(1)).join(" ");
  return `<svg class="sparkline" viewBox="0 0 ${l} ${h}" preserveAspectRatio="none">
    <defs><linearGradient id="g${couleur.slice(1)}" x1="0" y1="0" x2="0" y2="1">
      <stop offset="0" stop-color="${couleur}" stop-opacity=".35"/><stop offset="1" stop-color="${couleur}" stop-opacity="0"/></linearGradient></defs>
    <path d="${d} L${l} ${h} L0 ${h}Z" fill="url(#g${couleur.slice(1)})" stroke="none"/>
    <path d="${d}" stroke="${couleur}" fill="none"/></svg>`;
}

function carteKpi(icone, label, valeur, detail, serie, couleur, neutre) {
  return `<div class="carte glass kpi">
    <div class="kpi-haut"><div class="kpi-icone">${icone}</div></div>
    <div class="kpi-label">${label}</div>
    <div class="kpi-valeur">${valeur}</div>
    <div class="kpi-detail ${neutre ? "neutre" : ""}">${detail}</div>
    ${serie ? sparkline(serie, couleur) : ""}</div>`;
}

// zoom = true : l'échelle part du minimum (utile quand les valeurs sont proches)
function barresVerticales(cible, donnees, etiquette, valeur, texteBulle, zoom, format) {
  const max = Math.max(...donnees.map(valeur));
  const base = zoom ? Math.min(...donnees.map(valeur)) * 0.85 : 0;
  cible.innerHTML = "";
  donnees.forEach((d, i) => {
    const col = document.createElement("div");
    col.className = "barre-col";
    const hauteur = Math.max(4, (valeur(d) - base) / (max - base) * 100);
    col.innerHTML = `<div class="barre ${valeur(d) === max ? "max" : ""}"
        style="height:${hauteur}%;animation-delay:${i * 40}ms"></div>
      <span class="barre-label">${format ? "<b>" + format(valeur(d)) + "</b>" : ""}${etiquette(d)}</span>`;
    infobulle(col.firstElementChild, texteBulle(d));
    cible.appendChild(col);
  });
}

function barresHorizontales(cible, donnees, nom, valeur, format, seuil) {
  const max = Math.max(...donnees.map(valeur));
  cible.innerHTML = donnees.map((d, i) => {
    const v = valeur(d);
    const classe = seuil === undefined ? "" : v >= seuil ? "haut" : "bas";
    return `<div class="bh"><span class="bh-nom" title="${nom(d)}">${nom(d)}</span>
      <div class="bh-piste"><div class="bh-rempli ${classe}" style="width:${v / max * 100}%;animation-delay:${i * 50}ms"></div></div>
      <span class="bh-val">${format(v)}</span></div>`;
  }).join("");
}

function jauge(cible, valeur, libelle, couleur) {
  const r = 70, c = 2 * Math.PI * r;
  cible.innerHTML = `<svg viewBox="0 0 170 170">
      <circle class="fond-jauge" cx="85" cy="85" r="${r}"/>
      <circle class="valeur-jauge" cx="85" cy="85" r="${r}" stroke="${couleur}"
        stroke-dasharray="${c}" stroke-dashoffset="${c}"/></svg>
    <div class="jauge-texte"><div><b>${(valeur * 100).toFixed(0)}%</b><span>${libelle}</span></div></div>`;
  requestAnimationFrame(() => setTimeout(() =>
    (cible.querySelector(".valeur-jauge").style.strokeDashoffset = c * (1 - valeur)), 50));
}

const ICONES = {
  annonces: '<svg viewBox="0 0 24 24"><path d="M14 3H6a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V9z"/><path d="M14 3v6h6M8 13h8M8 17h5"/></svg>',
  postes: '<svg viewBox="0 0 24 24"><circle cx="9" cy="8" r="4"/><path d="M2 21a7 7 0 0 1 14 0M17 11l2 2 4-4"/></svg>',
  visites: '<svg viewBox="0 0 24 24"><path d="M2 12s4-7 10-7 10 7 10 7-4 7-10 7S2 12 2 12z"/><circle cx="12" cy="12" r="3"/></svg>',
  admin: '<svg viewBox="0 0 24 24"><path d="M3 21h18M5 21V9l7-5 7 5v12M9 21v-6h6v6"/></svg>',
  auc: '<svg viewBox="0 0 24 24"><path d="M3 3v18h18"/><path d="M7 14c3-1 5-6 13-8"/></svg>',
  cible: '<svg viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"/><circle cx="12" cy="12" r="4"/></svg>',
};

/* =========================================================================
   PAGE ACCUEIL
   ========================================================================= */
async function chargerAccueil() {
  const heure = new Date().getHours();
  $("salutation").textContent = (heure < 18 ? "Bonjour" : "Bonsoir") + ", Yassir & Mustapha";

  chargerFlux();
  const r = await api("/api/resume");
  const g = r.globale, annees = r.par_annee;
  const n = annees.length, derniere = annees[n - 2], avant = annees[n - 3];   // dernière année complète
  const evol = (derniere.annonces / avant.annonces - 1) * 100;

  $("kpis").innerHTML =
    carteKpi(ICONES.annonces, "Annonces publiées", nombre(g.annonces),
      `${evol >= 0 ? "+" : ""}${evol.toFixed(0)} % en ${derniere.annee} vs ${avant.annee}`,
      annees.map(a => a.annonces), "#4f8cff") +
    carteKpi(ICONES.postes, "Postes ouverts", nombre(g.postes),
      `${g.premiere_annee} → ${g.derniere_annee}`, annees.map(a => a.postes), "#34d399", true) +
    carteKpi(ICONES.visites, "Visites médianes / annonce", nombre(g.mediane_visites),
      "la médiane baisse : biais d'exposition", annees.map(a => a.mediane_visites), "#fb923c", true) +
    carteKpi(ICONES.admin, "Administrations", nombre(g.administrations),
      r.par_type.map(t => t.type_employeur.split("_")[0] + " " + nombre(t.annonces)).join(" · "),
      null, null, true);

  $("pastille-croissance").textContent = `${evol >= 0 ? "+" : ""}${evol.toFixed(0)} % sur un an`;
  barresVerticales($("barres-annees"), annees, a => a.annee, a => a.annonces,
    a => `<b>${a.annee}</b><br>${nombre(a.annonces)} annonces<br>${nombre(a.postes)} postes`);

  const m = r.precision_modele;
  jauge($("jauge-modele"), m.accuracy, "bonnes prédictions", "#34d399");
  $("legende-jauge").innerHTML = `AUC ${m.auc.toFixed(3)} · F1 ${m.f1.toFixed(3)}`;

  const annoncesRecentes = await api("/api/annonces");
  $("dernieres-annonces").innerHTML = annoncesRecentes.slice(0, 5).map((a, i) => `
    <div class="item"><div class="item-icone" style="background:${COULEURS[i % 6]}33;color:${COULEURS[i % 6]}">${(a.administration || "?")[0]}</div>
      <div class="item-texte"><b>${a.poste || "-"}</b><span>${a.administration} · ${a.date_publication}</span></div>
      <div class="item-droite">${nombre(a.nb_visites)} vues</div></div>`).join("");

  const an = await api("/api/analyses");
  chargees.analysesDonnees = an;
  $("top-admins").innerHTML = an.administrations.slice(0, 5).map((a, i) => `
    <div class="item"><div class="item-icone" style="background:${COULEURS[i % 6]}33;color:${COULEURS[i % 6]}">${i + 1}</div>
      <div class="item-texte"><b>${a.administration}</b><span>${nombre(a.postes)} postes</span></div>
      <div class="item-droite">${nombre(a.annonces)}</div></div>`).join("");
}

async function chargerFlux() {
  const f = await api("/api/flux");
  const e = f.etat;
  $("flux-etat").innerHTML = `
    <div class="mini"><b>${nombre(e.lignes)}</b><span>annonces ingérées</span></div>
    <div class="mini"><b>${nombre(e.fichiers)}</b><span>micro-batchs (mois)</span></div>`;
  $("flux-fichiers").innerHTML = f.derniers_fichiers.map(x => `
    <div class="item"><div class="item-icone" style="background:#34d39933;color:#34d399">
      <svg viewBox="0 0 24 24"><path d="M12 3v12M7 10l5 5 5-5M5 21h14"/></svg></div>
      <div class="item-texte"><b>${x.fichier_source}</b><span>${(x.ts || "").replace("T", " ").slice(0, 19)}</span></div>
      <div class="item-droite">${nombre(x.lignes)}</div></div>`).join("");
}
setInterval(() => { if (document.querySelector("#page-accueil.actif")) chargerFlux(); }, 5000);

/* =========================================================================
   PAGE ANALYSES
   ========================================================================= */
async function chargerAnalyses() {
  const a = chargees.analysesDonnees || await api("/api/analyses");
  const p = d => d.pct_audience_forte;
  barresHorizontales($("an-familles"), a.familles, d => d.famille_poste.replaceAll("_", " "), p, v => v + " %", 50);
  barresHorizontales($("an-durees"), a.durees, d => d.duree.slice(3), p, v => v + " %", 50);
  const mois = ["jan", "fév", "mar", "avr", "mai", "juin", "juil", "août", "sep", "oct", "nov", "déc"];
  barresVerticales($("an-mois"), a.mois, d => mois[d.mois - 1], p,
    d => `<b>${mois[d.mois - 1]}</b><br>${p(d)} % d'audience forte<br>${nombre(d.annonces)} annonces`, true, v => v.toFixed(0) + "%");
  barresVerticales($("an-jours"), a.jours, d => d.jour.slice(0, 3), p,
    d => `<b>${d.jour}</b><br>${p(d)} % d'audience forte<br>${nombre(d.annonces)} annonces`, true, v => v.toFixed(0) + "%");
  $("an-admins").innerHTML = `<tr><th>Administration</th><th>Type</th><th>Annonces</th><th>Postes</th>
      <th>Visites médianes</th><th>% audience forte</th></tr>` +
    a.administrations.map(d => `<tr><td>${d.administration}</td><td>${d.type_employeur.replaceAll("_", " ")}</td>
      <td>${nombre(d.annonces)}</td><td>${nombre(d.postes)}</td><td>${nombre(d.mediane_visites)}</td>
      <td><span class="tag ${d.pct_audience_forte >= 50 ? "fort" : "faible"}">${d.pct_audience_forte} %</span></td></tr>`).join("");
}

/* =========================================================================
   PAGE PRÉDICTION
   ========================================================================= */
let ADMINS = [];
async function chargerPrediction() {
  const o = await api("/api/options");
  ADMINS = o.administrations;
  $("f-admin").innerHTML = ADMINS.map((a, i) =>
    `<option value="${i}">${a.administration} (${nombre(a.volume_admin)} annonces)</option>`).join("");
  $("f-date").value = new Date().toISOString().slice(0, 10);
}

$("formulaire").addEventListener("submit", async e => {
  e.preventDefault();
  const f = Object.fromEntries(new FormData(e.target));
  const admin = ADMINS[f.administration];
  Object.assign(f, { type_employeur: admin.type_employeur, categorie_admin: admin.categorie_admin,
                     volume_admin: admin.volume_admin });
  $("resultat").innerHTML = '<p class="vide">Spark calcule la prédiction…</p>';
  const r = await api("/api/predire", { method: "POST", headers: { "Content-Type": "application/json" },
                                        body: JSON.stringify(f) });
  const couleur = r.audience_forte ? "#34d399" : "#fb923c";
  const gain = (g) => g > 0.005 ? `(+${(g * 100).toFixed(1)} points)` : "(déjà optimal)";
  $("resultat").innerHTML = `
    <div class="resultat-haut"><div class="jauge" id="jauge-pred"></div>
      <div><div class="verdict" style="color:${couleur}">${r.audience_forte ? "Audience forte probable" : "Audience faible probable"}</div>
        <p class="sous-titre">Famille de poste détectée : <b>${r.famille_detectee.replaceAll("_", " ")}</b></p></div></div>
    <div class="conseil">💡 <b>Recommandation</b> : publier un <b>${r.conseil.jour}</b> ${gain(r.conseil.gain_jour)}
      et laisser <b>${r.conseil.duree} jours</b> pour candidater ${gain(r.conseil.gain_duree)}.</div>
    <div class="grille-2" style="margin:0">
      <div><h3 style="font-size:13px;margin-bottom:10px">Si on publie un autre jour…</h3><div id="p-jours" class="barres-h"></div></div>
      <div><h3 style="font-size:13px;margin-bottom:10px">Si on change la durée…</h3><div id="p-durees" class="barres-h"></div></div>
    </div>`;
  jauge($("jauge-pred"), r.probabilite, "probabilité", couleur);
  barresHorizontales($("p-jours"), r.par_jour, d => d.jour, d => d.probabilite, pct, 0.5);
  barresHorizontales($("p-durees"), r.par_duree, d => d.duree + " jours", d => d.probabilite, pct, 0.5);
});

/* =========================================================================
   PAGE MODÈLE
   ========================================================================= */
async function chargerModele() {
  const { metriques, importance } = await api("/api/modele");
  const comp = metriques.comparaison, best = comp["GBT optimise (CV)"];
  $("kpis-modele").innerHTML =
    carteKpi(ICONES.auc, "AUC (aire sous la courbe ROC)", best.auc.toFixed(3), "1 = parfait, 0,5 = hasard", null, null, true) +
    carteKpi(ICONES.cible, "Accuracy", pct(best.accuracy), "annonces bien classées", null, null, true) +
    carteKpi(ICONES.postes, "Précision / Rappel", `${pct(best.precision)}`, `rappel ${pct(best.rappel)}`, null, null, true) +
    carteKpi(ICONES.annonces, "Jeu d'apprentissage", nombre(metriques.taille.train),
      `+ ${nombre(metriques.taille.test)} annonces de test`, null, null, true);

  const meilleur = Object.entries(comp).filter(([k]) => !k.includes("temporel"))
    .sort((a, b) => b[1].auc - a[1].auc)[0][0];
  $("tab-modeles").innerHTML = `<tr><th>Modèle</th><th>AUC</th><th>Accuracy</th><th>F1</th><th>Précision</th><th>Rappel</th></tr>` +
    Object.entries(comp).map(([nom, m]) => `<tr class="${nom === meilleur ? "meilleur" : ""}"><td>${nom}</td>
      <td>${m.auc.toFixed(3)}</td><td>${m.accuracy.toFixed(3)}</td><td>${m.f1.toFixed(3)}</td>
      <td>${m.precision.toFixed(3)}</td><td>${m.rappel.toFixed(3)}</td></tr>`).join("") +
    `<tr><td colspan="6" class="sous-titre">Meilleurs paramètres (validation croisée) : ${JSON.stringify(metriques.meilleurs_parametres)}</td></tr>`;

  const c = metriques.matrice_confusion, v = k => c[k] || 0;
  $("confusion").innerHTML = `
    <div class="entete-c"></div><div class="entete-c">prédit faible</div><div class="entete-c">prédit forte</div>
    <div class="entete-c">réel faible</div><div class="ok"><b>${nombre(v("reel_0_predit_0"))}</b>vrais négatifs</div>
      <div class="ko"><b>${nombre(v("reel_0_predit_1"))}</b>faux positifs</div>
    <div class="entete-c">réel forte</div><div class="ko"><b>${nombre(v("reel_1_predit_0"))}</b>faux négatifs</div>
      <div class="ok"><b>${nombre(v("reel_1_predit_1"))}</b>vrais positifs</div>`;

  barresHorizontales($("importance"), importance,
    d => d.variable.replace("_ohe_", " = ").replace("_imp", "").replaceAll("_", " "),
    d => d.importance, v => (v * 100).toFixed(1) + " %");
}

/* =========================================================================
   PAGE PIPELINE
   ========================================================================= */
async function chargerPipeline() {
  const [r, f, m] = await Promise.all([api("/api/resume"), api("/api/flux"), api("/api/modele")]);
  const t = m.metriques.taille, best = m.metriques.comparaison["GBT optimise (CV)"];
  const etapes = [
    ["Collecte", "API CKAN · pandas", "Téléchargement des 3 jeux « Concours » de data.gov.ma, fusion en CSV.", nombre(f.etat.lignes) + " annonces", "01_collecte.py"],
    ["Flux simulé", "Python", "Les annonces sont déposées mois par mois dans un dossier, comme un flux en direct.", nombre(f.etat.fichiers) + " fichiers", "02_simulateur_flux.py"],
    ["Streaming", "Structured Streaming", "readStream + micro-batchs, écriture Parquet (bronze) et KPI en temps réel.", nombre(f.etat.lignes) + " ingérées", "03_streaming.py"],
    ["Spark SQL", "vues SQL · fenêtres", "Typage, qualité, doublons, familles de postes, cible relative au trimestre.", nombre(r.globale.annonces) + " propres", "04_preparation_sparksql.py"],
    ["MLlib", "Pipeline · GBT · CV", "3 modèles comparés, réglage par validation croisée, contrôle temporel.", nombre(t.train + t.test) + " annonces · AUC " + best.auc.toFixed(2), "05_modele_mllib.py"],
    ["Application", "Flask + Spark", "Backend Spark SQL + modèle chargé ; interface de consultation et de simulation.", "5 pages · 7 routes /api", "app/serveur.py"],
  ];
  $("pipeline").innerHTML = etapes.map((e, i) => `<div class="carte glass etape">
    <div class="etape-num">${i + 1}</div><h3>${e[0]}</h3><div class="outil">${e[1]}</div>
    <p>${e[2]}</p><div class="chiffre">${e[3]}</div><div class="script">${e[4]}</div></div>`).join("");
}

const CHARGEURS = { accueil: chargerAccueil, analyses: chargerAnalyses, prediction: chargerPrediction,
                    modele: chargerModele, pipeline: chargerPipeline };
ouvrir("accueil");
