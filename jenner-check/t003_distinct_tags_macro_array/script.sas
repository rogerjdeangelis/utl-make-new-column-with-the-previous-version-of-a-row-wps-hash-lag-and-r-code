/* Adapted from rogerjdeangelis/utl-make-new-column-with-the-previous-version-of-a-row-wps-hash-lag-and-r-code

   Original used:
     libname sd1 "d:/sd1";
     Proc sql;
       select distinct tags into :_tg1- from sd1.have ;quit;
     %put &=sqlobs;
     %let _tgn = &sqlobs;
     %put &=_tg3;
     %put &=_tgn;

   This is the "generate a macro-variable array from a column's distinct
   values" building block the author uses to drive the %do_over
   code-generation step later in the file (the do_over macro itself is
   from a separate, undistributed macro library and isn't defined in this
   repo, so it's not included here -- but this PROC SQL INTO :array step
   is entirely self-contained, real code from the file, and runs as-is).

   Adapted for standalone execution:
     - libname points at ./input (bundled sample data) instead of d:/sd1
*/

options validvarname=upcase;
libname sd1 "./input";

data sd1.have;
   input ID TAGS $2.;
   cards;
1 A1
1 A2
2 A1
2 B2
2 C3
2 C4
3 A1
3 D4
3 C3
3 A4
3 B2
4 A2
4 B2
;;;;
run;quit;

/*----                                                                   ----*/
/*----  Create macro array                                               ----*/
/*----                                                                   ----*/

proc sql;
   select
      distinct tags
   into
      :_tg1-
   from
      sd1.have
;quit;

%put &=sqlobs;

%let _tgn = &sqlobs;

%put &=_tg3;
%put &=_tgn;
