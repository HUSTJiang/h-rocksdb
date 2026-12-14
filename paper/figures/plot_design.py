"""Draw the two-route example and the corresponding installation from vector primitives."""
from pathlib import Path
from io import BytesIO
import argparse
import matplotlib
matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.patches import Rectangle, FancyArrowPatch
from matplotlib.lines import Line2D

ROOT = Path(__file__).resolve().parent
INK, MUTED = "#162f3a", "#465962"
TEAL, LIGHT = "#006c70", "#e2f3f0"
BLUE, SKY = "#305c89", "#eaf1fa"
CLAY, SAND = "#994310", "#fff0df"
EDGE = "#98aaaf"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 8.1, "pdf.fonttype": 42,
                     "mathtext.fontset": "dejavusans", "svg.fonttype": "none",
                     "svg.hashsalt": "routelsm-examples"})


class Canvas:
    def __init__(self, width, height):
        self.fig = plt.figure(figsize=(width / 72, height / 72))
        self.ax = self.fig.add_axes([0,0,1,1])
        self.ax.set(xlim=(0,width), ylim=(height,0))
        self.ax.axis("off")

    def text(self, x, y, label, color=INK, *, size=8.1, bold=False, left=False):
        self.ax.text(x, y, label, va="center", ha="left" if left else "center", color=color,
                     fontsize=size, fontweight="bold" if bold else "normal", zorder=5)

    def box(self, x, y, w, h, label, fc="white", ec=EDGE, color=INK, bold=False):
        self.ax.add_patch(Rectangle((x,y),w,h,fc=fc,ec=ec,lw=.65,zorder=2))
        if label:
            self.text(x+w/2,y+h/2,label,color,bold=bold)

    def rule(self, x0, y0, x1, y1, color=EDGE, lw=.65, dashed=False):
        self.ax.add_line(Line2D([x0,x1],[y0,y1],color=color,lw=lw,ls="--" if dashed else "-"))

    def arrow(self, x0, y0, x1, y1, color=INK):
        self.ax.add_patch(FancyArrowPatch((x0,y0),(x1,y1),arrowstyle="-|>",color=color,
                                         shrinkA=0,shrinkB=0,lw=.85,mutation_scale=7,zorder=4))

    def save(self, name, check):
        for ext, meta in (("pdf", {"CreationDate":None, "ModDate":None}), ("svg",{"Date":None})):
            data = BytesIO()
            self.fig.savefig(data, format=ext, metadata=meta)
            path = ROOT / f"{name}.{ext}"
            if check:
                if data.getvalue() != path.read_bytes():
                    raise ValueError(path)
            else:
                path.write_bytes(data.getvalue())
        plt.close(self.fig)


def lookup(check):
    g = Canvas(505, 149)
    g.text(2, 7, "(a) Pinned file view  V", bold=True, left=True, size=9)
    g.text(188, 7, "(b) Select a source", bold=True, left=True, size=9)
    g.text(352, 7, "(c) Verify the full key", bold=True, left=True, size=9)
    g.rule(179, 2,179,145)
    g.rule(343, 2,343,145)
    # Both routes start at N, U. The rest of the example follows route 0.
    g.text(2,23,"Shared upper files",left=True,color=MUTED)
    g.box(3,32,79,18,"N    y @ 9",LIGHT,TEAL,TEAL,True)
    g.box(89,32,80,18,"U    w @ 7")
    g.rule(42,54,129,54)
    g.rule(85,50,85,54)
    for x in (42,129):
        g.arrow(x,54,x,62,MUTED)
    g.text(42,69,"Route 0",TEAL,bold=True)
    g.text(129,69,"Route 1",MUTED)
    for x, labels in ((3,("P","Q")),(90,("R","T"))):
        for j,label in enumerate(labels):
            active = x==3
            g.box(x+41*j,77,37,17,label, SKY if active else "white",
                  BLUE if active else EDGE,BLUE if active else MUTED,active)
    g.text(42,102,"x @ 5      z @ 4",BLUE)
    g.text(129,102,"Other keys",MUTED)
    g.rule(2,110,170,110)
    g.text(2,118,"Disjoint bottom ranges per route",MUTED,left=True,size=7.9)
    for i,x in enumerate((3,44,90,131)):
        g.box(x,126,37,17,("B₀","B₁","B₂","B₃")[i])
    g.text(188,23,"Get(x) in route 0",TEAL,bold=True,left=True)
    g.box(188,32,146,18,"Class c contains x and y",LIGHT,TEAL,TEAL)
    g.arrow(261,50,261,60,TEAL)
    g.text(188,68,"Class",MUTED,left=True)
    g.text(250,68,"Owner",MUTED)
    g.text(311,68,"Action",MUTED)
    g.rule(188,75,334,75)
    for i,(key,owner,action) in enumerate((("c","N","Try N"),("d","Q","Try Q"),("Absent","—","Bottom"),
                                          ("Marker","—","In order"))):
        y=84+i*17
        if i==0:
            g.box(188,y-8,146,16,None,LIGHT,LIGHT)
        for x,t in ((208,key),(250,owner),(310,action)):
            g.text(x,y,t,TEAL if i==0 else INK,bold=i==0)
    g.arrow(334,84,351,84,TEAL)
    g.text(352,23,"Canonical upper order",MUTED,left=True)
    for i,(x,t) in enumerate(((352,"N"),(392,"U"),(432,"P"),(472,"Q"))):
        active = i in (0,2)
        fill,border = [(LIGHT,TEAL),("white",EDGE),(SKY,BLUE),("white",EDGE)][i]
        g.box(x,32,29,18,t,fill,border,border if active else INK,active)
        if i<3:
            g.arrow(x+29,41,x+39,41,MUTED)
    g.text(352,64,"The owner can be too early.",left=True)
    g.box(352,75,149,18,"N    No match for x",LIGHT,TEAL,TEAL,True)
    g.arrow(426,93,426,101,MUTED)
    g.box(352,102,149,17,"U    No record for x")
    g.arrow(426,119,426,125,MUTED)
    g.box(352,126,149,17,"P    Return visible x @ 5",SKY,BLUE,BLUE,True)
    g.save("design_overview", check)


def install(check):
    g = Canvas(245, 146)
    g.text(2,7,"Which entries still need an owner?",bold=True,left=True,size=9)
    g.text(2,24,"Plan",left=True,bold=True)
    g.text(2,46,"Flush",left=True,bold=True)
    g.text(2,68,"Install",left=True,bold=True)
    for y in (15,37,59):
        if y!=15:
            g.box(52,y,39,18,"N   y",LIGHT,TEAL,TEAL,True)
        g.box(96,y,39,18,"U   w")
        if y!=59:
            g.box(140,y,47,18,"P   x",SKY,BLUE,BLUE)
            g.box(192,y,47,18,"Q   z",SKY,BLUE,BLUE)
        else:
            g.box(140,y,99,18,"Bottom    x, z",SKY,BLUE,BLUE,True)
    g.text(2,91,"Class",left=True,color=MUTED)
    for x,t in ((69,"Plan"),(115,"Flush"),(189,"After install")):
        g.text(x,91,t,MUTED)
    g.rule(1,98,241,98)
    for y,c,plan,flush,new,fill,color in ((110,"c (x, y)","P","N","Keep N",LIGHT,TEAL),
                                         (132,"d (z)","Q","Q","Skip upper files",SKY,BLUE)):
        g.text(2,y,c,left=True)
        g.text(69,y,plan,BLUE)
        g.arrow(82,y,101,y,MUTED)
        g.text(115,y,flush,TEAL if c.startswith("c") else BLUE,bold=True)
        g.box(140,y-9,99,18,new,fill,color,color,True)
    g.save("ownership_example", check)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    options = parser.parse_args()
    lookup(options.check)
    install(options.check)
