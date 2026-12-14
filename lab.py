"""Start the optional browser lab without a separate receiver."""
import argparse
from pathlib import Path
from minitcp.lab import serve

if __name__ == '__main__':
    parser=argparse.ArgumentParser(description='Mini-TCP Ultimate browser laboratory')
    parser.add_argument('--file',default=str(Path(__file__).with_name('sample.bin')))
    parser.add_argument('--port',type=int,default=0)
    parser.add_argument('--no-browser',action='store_true')
    parser.add_argument('--studio',action='store_true',help='Compatibility option; opens the unified dashboard')
    args=parser.parse_args()
    try:
        serve(args.file,args.port,not args.no_browser,studio=args.studio)
    except (OSError,ValueError) as exc:
        parser.exit(1,f'Lab could not start: {exc}\n')
