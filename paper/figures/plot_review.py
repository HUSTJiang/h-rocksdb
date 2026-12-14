"""Plot the two matched four-engine comparisons used in the main text."""
import argparse
import csv
import io
from plot_matched import DATA, HERE, panels, samples, require, plt
from plot_sensitivity import FOUR


def render(check):
    with (DATA/"windows.csv").open(newline="") as f:
        data=samples(csv.DictReader(f))
    chosen={t:{a:x[a] for a,*_ in FOUR} for t,x in data.items()}
    for mixed,name in ((False,"dbbench_matched"),(True,"ycsb_matched")):
        fig=panels(chosen,mixed,profiles=FOUR,reference=None)
        pdf=io.BytesIO()
        fig.savefig(pdf,format="pdf",metadata={"CreationDate":None,"ModDate":None})
        target=HERE/(name+".pdf")
        if check:
            require(target.read_bytes()==pdf.getvalue(),name)
        else:
            target.write_bytes(pdf.getvalue())
        plt.close(fig)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--check",action="store_true")
    render(p.parse_args().check)
