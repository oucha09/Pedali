"""Tableau autonome. Lecture locale du fichier de référence ou des résultats Spark."""
from reference import *
import networkx as nx
import matplotlib.pyplot as plt
import math
def draw(ranks):
    G=nx.DiGraph()
    G.add_nodes_from(sorted(k for k in stations if k.startswith("S-MAR")))
    for (a,b,p),n in edges.items():
        if a in G:G.add_edge(a,b,weight=G.get_edge_data(a,b,{}).get("weight",0)+n)
    pos=nx.circular_layout(G)
    for i,k in enumerate(["003","004","005"]):
        pos["S-MAR-"+k]=[(0,-.48),(.46,.32),(-.46,.32)][i]
    fig,ax=plt.subplots(figsize=(8,8))
    ax.set_aspect("equal")
    for big in [False,True]:
        es=[(a,b) for a,b,d in G.edges(data=True) if (d["weight"]>=50)==big]
        nx.draw_networkx_edges(G,pos,edgelist=es,width=[G[a][b]["weight"]*.027 for a,b in es],
                     edge_color="#e37635" if big else "#407580",alpha=.92 if big else .37,arrows=True,
                     arrowsize=23 if big else 3,node_size=[115*ranks[k] for k in G],ax=ax)
    nx.draw_networkx_nodes(G,pos,node_color="#00685e",node_size=[115*ranks[k] for k in G],ax=ax)
    for i,k in enumerate(["003","004","005"]):
        x,y=pos["S-MAR-"+k]
        ax.text(x,y+(.12 if i else -.12),k,ha="center",fontsize=19,weight="bold",color="#103043")
    ax.set_axis_off()
    fig.tight_layout(pad=0)
    fig.savefig("reseau.png",bbox_inches="tight",dpi=155)
    plt.close(fig)

def table(headers,rows):
    return "<table><thead><tr>"+"".join("<th>"+h+"</th>" for h in headers)+"</tr></thead><tbody>"+"".join("<tr>"+"".join(f"<td>{v}</td>" for v in row)+"</tr>" for row in rows)+"</tbody></table>"
def build():
    G=nx.MultiDiGraph()
    G.add_nodes_from(stations)
    G.add_edges_from((a,b) for a,b,p in edges)
    # Dix itérations de PageRank, masse totale égale au nombre de stations.
    pr=dict.fromkeys(G,1.)
    for _ in range(10):
        prev=pr
        pr=dict.fromkeys(G,.15)
        for a,b in G.edges():pr[b]+=.85*prev[a]/G.out_degree(a)
    live=""
    if "--spark" in __import__("sys").argv:
        from common import session,lake
        s=session("Pedali-Dashboard")
        pr={r.id:r.pagerank for r in s.read.parquet(lake+"/gold/graph_analysis/type=gf").collect()}
        kpi=s.read.format("delta").load(lake+"/gold/kpi_city_10min").orderBy("window",ascending=False).limit(20).collect()
        live="<h2>Dernières fenêtres closes · UTC</h2>"+table(["Ville","Début","Trajets","MAD","Durée (s)"],[(r.city,r.window.start,r.trips,r.mad,round(r.mean_s)) for r in kpi])
        s.stop()
    draw(pr)
    body="""<!doctype html><html lang="fr"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>Pedali · Exploitation</title>
<style>body{max-width:1060px;margin:5% auto;padding:0 4%;color:#143342;font:18px system-ui}h1{font-size:3em;margin:0}h2{margin-top:2em}small,b{color:#007065}table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}td,th{padding:10px;text-align:right;border-bottom:1px solid #d4e2e1}td:first-child,th:first-child{text-align:left}th{background:#eaf5f1}select{font:inherit;padding:6px}img{width:100%;max-width:540px}section{overflow:auto}strong{color:#be501c}</style>
<small>PEDALI.MA &nbsp; / &nbsp; EXPLOITATION</small><h1>Mobilité partagée</h1>"""+live+"""<section><h2>Historique simulé du 15 novembre 2026</h2><p>14 402 trajets terminés après dédoublonnage. <b>273 896,66 MAD</b> de recettes.</p>"""
    rows=[]
    for city in sorted(set(x["city"] for x in end)):
        z=[x for x in end if x["city"]==city]
        rows.append((city,len(z),f"{amount(z):.2f}",round(sum(x["duration_s"] for x in z)/len(z)/60,1)))
    body+=table(["Ville","Trajets","MAD","Minutes par trajet"],rows)
    body+='<h2>Stations à surveiller</h2><select onchange="document.querySelectorAll(\'article\').forEach(a=>a.hidden=a.id!=this.value)">'+''.join(f'<option>{p}</option>' for p in ["matin","journee","soir"])+'</select>'
    for p in ["matin","journee","soir"]:
        rows=sorted([(k,net[k,p],v["capacity"],round(pr[k],3),"Réapprovisionner" if net[k,p]<0 else "Délester") for k,v in stations.items() if abs(net[k,p])/v["capacity"]>=.3],key=lambda x:-abs(x[1]/x[2]))
        body+=f'<article id="{p}" {"hidden" if p!="matin" else ""}>'+table(["Station","Solde","Capacité","PageRank","Action"],rows[:10])+"</article>"
    body+="""<p>Vérifier le stock avant tout transfert. Le solde cumule les mouvements de la période.</p></section>
<h2>Maintenance</h2><p><strong>479 signalements</strong> concernent le vélo électrique V-EB-0931. Contrôler le véhicule avant sa remise en service.</p>
<h2>Marrakech · Réseau des 100 stations</h2><p>La surface indique le PageRank et la largeur des flèches représente le nombre de trajets. Les positions sont schématiques.</p><img src="reseau.png" alt="Circuit 003 vers 004 vers 005 puis 003"></html>"""
    Path("dashboard.html").write_text(body,encoding="utf8")
if __name__=="__main__":build()