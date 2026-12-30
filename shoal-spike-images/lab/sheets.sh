#!/bin/bash
# Draws one sheet a terminal in the lab's container: a row a way in, a column a stage
set -u
for term in $TERMS; do
    {
        sheet=()
        for way in $WAYS; do
            for stage in 1-open 3-moved 4-narrow 5-closed; do
                shot=/out/$term/$way/$stage.png
                [ -e "$shot" ] && sheet+=(-label "$way $stage" "$shot") || sheet+=(-label "$way $stage none" xc:black)
            done
        done
        montage -font /usr/share/fonts/truetype/dejavu/DejaVuSans.ttf "${sheet[@]}" -tile 4x -geometry 560x400+4+4 \
            "/out/$term/sheet.png"
    } &
done
wait
