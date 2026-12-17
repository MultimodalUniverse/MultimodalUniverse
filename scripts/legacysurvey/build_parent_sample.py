import argparse
import glob
import os
from functools import partial
from multiprocessing import Pool
from typing import Dict, List

import astropy.units as u
import h5py
import healpy as hp
import numpy as np
import skimage
from astropy.coordinates import SkyCoord
from astropy.io import fits
from astropy.nddata import Cutout2D
from astropy.table import Table, join, vstack
from astropy.wcs import WCS
from filelock import FileLock
from PIL import Image, ImageOps
from tqdm import tqdm

ARCSEC_PER_PIXEL = 0.262
_healpix_nside = 16
_cutout_size = 160
_filters = ['DES-G', 'DES-R', 'DES-I', 'DES-Z']

_utf8_filter_type = h5py.string_dtype("utf-8", 5)
_utf8_filter_typeb = h5py.string_dtype("utf-8", 16)

OBJECT_TYPE_COLOR = {
    name: i
    for i, name in enumerate(["PSF", "REX", "EXP", "DEV", "SER", "DUP"], start=1)
}
NEARBY_CATALOG_INFORMATION = [
    "FLUX_G",
    "FLUX_R",
    "FLUX_I",
    "FLUX_Z",
    "SHAPE_R",
    "SHAPE_E1",
    "SHAPE_E2",
    "TYPE",
    "X",
    "Y",
]


class CatalogSelector:
    def __init__(self, catalog: Table, cutout: Cutout2D):
        self.cutout = cutout
        center_coordinates = cutout.wcs.wcs_pix2world(*cutout.input_position_cutout, 0)
        self.center_coordinates = SkyCoord(
            ra=center_coordinates[0] * u.deg, dec=center_coordinates[1] * u.deg
        )
        self.original_catalog = catalog
        # Retrieve the objects in the catalog that lie in the cutout
        self.catalog = self.select()

    def get_pixel_separation(self, catalog_coordinates: SkyCoord) -> np.ndarray:
        separations = self.center_coordinates.separation(catalog_coordinates)
        pixel_separations = separations / u.deg * u.deg.to(u.arcsec) / ARCSEC_PER_PIXEL
        return pixel_separations

    def get_within_cutout(self, catalog_coordinates: SkyCoord):
        i, j = self.cutout.wcs.world_to_array_index(catalog_coordinates)
        object_pixel_coordinates = np.array([j, i])
        # Bbox is ((ymin, ymax), (xmin, xmax))
        cutout_bbox = self.cutout.bbox_cutout
        lower = np.logical_and(
            object_pixel_coordinates[0] >= cutout_bbox[1][0],
            object_pixel_coordinates[1] >= cutout_bbox[0][0],
        )
        upper = np.logical_and(
            object_pixel_coordinates[0] < cutout_bbox[1][1],
            object_pixel_coordinates[1] < cutout_bbox[0][1],
        )
        within_cutout = np.logical_and(lower, upper)
        return within_cutout

    def select(self) -> Table:
        catalog_coordinates = SkyCoord(
            ra=self.original_catalog["RA"], dec=self.original_catalog["DEC"]
        )
        # First select coordinates within the circle
        # centered in the cutout and whose raidus equals its diagonal
        pixel_separations = self.get_pixel_separation(catalog_coordinates)
        close_object_indices = pixel_separations < (
            np.sqrt(2) * np.linalg.norm(self.cutout.shape) / 2
        )
        close_object_coordinates = catalog_coordinates[close_object_indices]
        # Then retrieve objects that actually lie in the cutout
        in_cutout_indices = self.get_within_cutout(close_object_coordinates)
        close_object_catalog = self.original_catalog[close_object_indices]
        in_cutout_object_catalog = close_object_catalog[in_cutout_indices]
        return in_cutout_object_catalog

    def get_object_mask(self) -> np.ndarray:
        mask = np.zeros(self.cutout.shape).astype(np.uint8)
        # Get catalob object pixel coordinates in cutout
        object_coordinates = SkyCoord(ra=self.catalog["RA"], dec=self.catalog["DEC"])
        i, j = self.cutout.wcs.world_to_array_index(object_coordinates)
        centers = np.stack([j, i]).T
        radii = self.catalog["SHAPE_R"].value / ARCSEC_PER_PIXEL
        object_types = self.catalog["TYPE"].value.astype(str)
        e1 = self.catalog["SHAPE_E1"].value
        e2 = self.catalog["SHAPE_E2"].value
        angle = 0.5 * np.arctan2(e2, e1)
        q = (1 - np.sqrt(e1**2 + e2**2)) / (1 + np.sqrt(e1**2 + e2**2))
        height = 2 * radii
        width = 2 * radii * q
        for c, h, w, a, t in zip(centers, height, width, angle, object_types):
            rr, cc = skimage.draw.ellipse(c[0], c[1], w, h, shape=self.cutout.shape, 
                                          rotation=a)
            mask[cc, rr] = OBJECT_TYPE_COLOR[t]
        return mask

    def get_brightest_object_catalog(
        self, n_objects: int = 20
    ) -> Dict[str, List[float]]:
        self.catalog.sort(keys="FLUX_I")
        brightest_object_data = {key: [] for key in NEARBY_CATALOG_INFORMATION}
        brightest_object_catalog = self.catalog[:n_objects]
        # Check there is at least one object
        # The center object should at least be in the catalog
        assert (
            len(brightest_object_catalog) > 0
        ), "The nearby catalog should at least contain one object."

        for obj in brightest_object_catalog:
            object_coordinates = SkyCoord(ra=obj["RA"]* u.deg, dec=obj["DEC"] * u.deg, unit="deg")
            x_ind, y_ind = self.cutout.wcs.world_to_array_index(object_coordinates)

            for key in NEARBY_CATALOG_INFORMATION:
                if key == "TYPE":
                    data = OBJECT_TYPE_COLOR[obj[key]]
                elif key == "X":
                    data = y_ind
                elif key == "Y":
                    data = x_ind
                else:
                    data = obj[key]
                brightest_object_data[key].append(data)

        # Pad with zeros data if necessary
        for _ in range(len(brightest_object_catalog), n_objects):
            for key in NEARBY_CATALOG_INFORMATION:
                brightest_object_data[key].append(0)

        return brightest_object_data


def print_healpix_error(err, healpix_filename: str):
    print(f"Failed to write {healpix_filename} due to {err}")


def select_observations(catalog, zmag_cut=21.0) -> List[bool]:
    """Selection function applied to retrieve relevant observation from the DECaLS DR10 South catalog.
    Observation are deemed relevant based on minimum magnitude, availability in all bands and bit masks.
    """
    # Magnitude cut
    mask_mag = (22.5 - 2.5*np.log10(catalog['FLUX_Z']/catalog['MW_TRANSMISSION_Z'])) < zmag_cut

    # Require observations in all bands
    flux_bands = ["G", "R", "I", "Z"]
    nobs = np.array([catalog["NOBS_" + fb] for fb in flux_bands]).T
    mask_obs = ~np.any(nobs == 0, axis=1)

    # Remove point sources
    mask_type = catalog["TYPE"] != "PSF"

    # Quality cuts
    # See definition of mask bits here:
    # https://www.legacysurvey.org/dr10/bitmasks/
    # This will remove all objects on the borders of images
    # or directly affected by brigh stars or saturating any of the bands
    maskbits = [0, 1, 2, 3, 4, 5, 6, 7, 11, 14, 15]
    mask_clean = np.ones(len(catalog), dtype=bool)
    m = catalog["MASKBITS"]
    for bit in maskbits:
        mask_clean &= (m & 2**bit) == 0

    return mask_mag & mask_clean & mask_obs & mask_type


def _read_catalog(sweep_file):
    try:
        catalog = Table.read(sweep_file)
    except Exception as e:
        print(f"Sweep file {sweep_file} raised error {e}")
        raise e
    selected = select_observations(catalog)
    catalog = catalog[selected]
    catalog['healpix'] = hp.ang2pix(_healpix_nside, catalog['RA'], catalog['DEC'], lonlat=True, nest=True)
    catalog['ra'] = catalog['RA']   # Renaming the coordinates to match multimodal universe convention 
    catalog['dec'] = catalog['DEC'] 
    return catalog

def build_catalog_dr10_south(legacysurvey_root_dir, output_dir, num_processes=1, n_output_files=10, proc_id=None):
    """ Process all sweep catalogs and apply selection function to build the parent sample.
    """
    # Get a list of all sweep files in the catalog directory
    sweep_files = glob.glob(os.path.join(legacysurvey_root_dir + '/dr10/south/sweep/10.1/', '*.fits'))
    print('Found {} sweep files'.format(len(sweep_files)))
    print('Number of output files: {}'.format(n_output_files))
    output_files = []
    # Read the files in parallel
    with Pool(num_processes) as pool:
        print('Successfully started pool')
        n_files = len(sweep_files)
        batch_size = n_files//n_output_files
        for i in range(n_output_files):
            if proc_id is not None and i != proc_id:
                continue
            print('processing chunk of files {} out of {}'.format(i, n_output_files))
            file_path = os.path.join(output_dir, 'dr10_south_{}.fits'.format(i))
            if os.path.exists(file_path):
                output_files.append(file_path)
                continue
            results = list(tqdm(pool.imap(_read_catalog, sweep_files[i*batch_size:(i+1)*batch_size]), total=batch_size))
            if i == n_output_files - 1:
                results += list(tqdm(pool.imap(_read_catalog, sweep_files[(i+1)*batch_size:])))
            parent_sample = vstack(results, join_type='exact')
            parent_sample.write(file_path, overwrite=True)
            output_files.append(file_path)
    return output_files


def _processing_fn(group: Table, legacysurvey_root_dir: str, group_filename: str):
    """Function that processes all the bricks that fall in a given healpix index"""
    print(f"Process healpix {group_filename}.")

    # Create unique object ids for the group
    group['gid'] = np.arange(len(group))

    # Group the objects by brick
    bricks = group.group_by('BRICKNAME')

    # Loop over the bricks
    for brick in bricks.groups:
        # Create a cutout for each object in the brick
        out_images = []

        brick_name = brick['BRICKNAME'][0]
        print(f"Process brick {brick_name}")
        brick_group = brick_name[:3]
        # Load all the images for this brick
        images = {}
        brick_path = os.path.join(legacysurvey_root_dir, f'dr10/south/coadd/{brick_group}/{brick_name}')

        # Check if the path to this brick exists, if not, we skip it
        if not os.path.exists(brick_path):
            continue

        for band in ['image-g', 'image-r', 'image-i', 'image-z', 
                     'invvar-g', 'invvar-r', 'invvar-i', 'invvar-z',
                     'maskbits']:
            image_filename = os.path.join(legacysurvey_root_dir, f'dr10/south/coadd/{brick_group}/{brick_name}', 'legacysurvey-{}-{}.fits.fz'.format(brick_name, band))
            with fits.open(image_filename) as hdul:
                images[band] = hdul[1].copy()

        model_image_filename = os.path.join(
            legacysurvey_root_dir,
            f"dr10/south/coadd/{brick_group}/{brick_name}",
            f"legacysurvey-{brick_name}-blobmodel.jpg",
        )
        model_image = Image.open(model_image_filename)
        model_image = ImageOps.flip(model_image)
        model_image = np.array(model_image)
        model_image = np.moveaxis(model_image, -1, 0)  # Reshape C, H, W

        rgb_image_filename = os.path.join(
            legacysurvey_root_dir,
            f"dr10/south/coadd/{brick_group}/{brick_name}",
            f"legacysurvey-{brick_name}-image.jpg",
        )
        rgb_image = Image.open(rgb_image_filename)
        rgb_image = ImageOps.flip(rgb_image)
        rgb_image = np.array(rgb_image)
        rgb_image = np.moveaxis(rgb_image, -1, 0)  # Reshape C, H, W

        # Post processing the mask to make it binary
        data = images['maskbits'].data 
        maskclean = np.ones_like(data, dtype=bool)
        set_maskbits = [0, 1, 2, 3, 4, 5, 6, 7, 11, 14, 15]         
        for bit in set_maskbits:
            maskclean &= (data & 2**bit)==0
        images['maskbits'].data = maskclean.astype(data.dtype)

        for obj in brick:
            # Create a cutout for each band
            ra, dec = obj['RA'], obj['DEC']
            wcs = WCS(images['image-g'].header)
            # Cutout2D takes 0-based pixel positions, so origin=0 (not the FITS 1)
            x, y = wcs.all_world2pix(ra, dec, 0)
            position = (x, y)
            size = (_cutout_size, _cutout_size)

            # Build image
            image = []
            for band in ['image-g', 'image-r', 'image-i', 'image-z']:
                image.append(Cutout2D(images[band].data, position, size, wcs=wcs).data)
            image = np.stack(image, axis=0)

            image_dim = image.shape[1:]
            # Skip cutouts who don't have the expected dimension
            if image_dim != size:
                continue

            # Build inverse variance
            invvar = []
            for band in ['invvar-g', 'invvar-r', 'invvar-i', 'invvar-z']:
                invvar.append(Cutout2D(images[band].data, position, size, wcs=wcs).data)
            invvar = np.stack(invvar, axis=0)

            # Build cutout catalog and mask
            cutout = Cutout2D(images["image-i"].data, position, size, wcs=wcs)
            catalog_selector = CatalogSelector(brick, cutout)
            cutout_mask = catalog_selector.get_object_mask()
            cutout_catalog = catalog_selector.get_brightest_object_catalog()

            # Build model image
            model_image_cutout = np.stack(
                [
                    Cutout2D(channel, position, size, wcs=wcs).data
                    for channel in model_image
                ]
            )
            model_image_cutout = np.moveaxis(model_image_cutout, 0, -1)

            # Build jpg image
            rgb_image_cutout = np.stack(
                [
                    Cutout2D(channel, position, size, wcs=wcs).data
                    for channel in rgb_image
                ]
            )
            rgb_image_cutout = np.moveaxis(rgb_image_cutout, 0, -1)

            # Build mask
            mask = Cutout2D(images['maskbits'].data, position, size, wcs=wcs).data

            obj_data = {
                "object_id": np.array(
                    f'{obj["BRICKNAME"]}-{obj["OBJID"]}', dtype=_utf8_filter_typeb
                ),
                "gid": obj["gid"],
                "image_band": np.array(
                    [f.lower().encode("utf-8") for f in _filters],
                    dtype=_utf8_filter_type,
                ),
                "image_ivar": invvar,
                "image_array": image,
                "image_mask": mask.astype("bool"),
                "image_psf_fwhm": np.array(
                    [obj[f"PSFSIZE_{b}"] for b in ["G", "R", "I", "Z"]]
                ),
                "image_scale": np.array([ARCSEC_PER_PIXEL for f in _filters]).astype(
                    np.float32
                ),
                "image_rgb": rgb_image_cutout,
                "blobmodel": model_image_cutout,
                "object_mask": cutout_mask,
            }
            for key, val in cutout_catalog.items():
                obj_data.update({f"catalog_{key}": val})
            out_images.append(obj_data)

        # If we didn't find any images, we return 0
        if len(out_images) == 0:
            continue

        # Aggregate all images into an astropy table
        images = Table({k: [d[k] for d in out_images] for k in out_images[0].keys()})

        # Join on object_id with the input catalog
        catalog = join(group, images, 'gid', join_type='inner')
            
        # Create the output directory if it does not exist
        out_path = os.path.dirname(group_filename)
        if not os.path.exists(out_path):
            os.makedirs(out_path, exist_ok=True)

        with FileLock(group_filename + ".lock"):
            if os.path.exists(group_filename):
                # Load the existing file and concatenate the data with current data
                with h5py.File(group_filename, 'a') as hdf5_file:
                    for key in catalog.colnames:
                        shape = catalog[key].shape
                        hdf5_file[key].resize(hdf5_file[key].shape[0] + shape[0], axis=0)
                        hdf5_file[key][-shape[0]:] = catalog[key]
            else:           
                # This is the first time we write the file, so we define the datasets
                with h5py.File(group_filename, 'w') as hdf5_file:
                    for key in catalog.colnames:
                        shape = catalog[key].shape
                        if len(shape) == 1:
                            hdf5_file.create_dataset(key, data=catalog[key], compression="lzf", chunks=True, maxshape=(None,))
                        else:
                            hdf5_file.create_dataset(key, data=catalog[key], compression="lzf", chunks=True, maxshape=(None, *shape[1:]))

        del catalog, images, out_images


def extract_cutouts(parent_sample, legacysurvey_root_dir,  output_dir, num_processes=1, proc_id=None, healpix_idx=None):
    """ Extract cutouts for all detections in the parent sample   
    """
    # Load catalog
    parent_sample = Table.read(parent_sample)

    # Group objects by healpix index
    groups = parent_sample.group_by('healpix')

    # Create output directory if it does not exist
    out_path = os.path.join(output_dir, 'dr10_south_21')
    
    # Loop over the groups
    map_args = []
    for group in groups.groups:
        if healpix_idx is not None and group['healpix'][0] not in healpix_idx:
            continue
        group_filename = os.path.join(out_path, 'healpix={}/001-of-001.hdf5'.format(group['healpix'][0]))
        map_args.append((group, legacysurvey_root_dir, group_filename))

    # Run the parallel processing
    with Pool(num_processes) as pool:
        results = []
        for arg in map_args:
            result = pool.apply_async(
                _processing_fn,
                arg,
                error_callback=partial(print_healpix_error, healpix_filename=arg[-1]),
            )
            results.append(result)
        # Wait for submitted jobs
        n_successful_jobs = 0
        for result in results:
            result.wait()
            if result.successful():
                n_successful_jobs += 1

    if n_successful_jobs == len(map_args):
        print("Done!")
    else:
        n_failed_jobs = len(map_args) - n_successful_jobs
        print(
            f"Warning, unexpected number of results, some files may not have been exported as expected."
            f" {n_failed_jobs} suspected failed jobs."
        )


def main(args):
    # Create the output directory if it doesn't exist
    if not os.path.exists(args.output_dir):
        os.makedirs(args.output_dir, exist_ok=True)

    # Check if ran as part of a slurm job, if so, only the procid will be processed
    slurm_procid = int(os.getenv('SLURM_PROCID')) if 'SLURM_PROCID' in os.environ else None

    # Build the catalogs
    catalog_files = build_catalog_dr10_south(args.data_dir, args.output_dir, 
                                             num_processes=args.num_processes,
                                             n_output_files=args.nsplits,
                                             proc_id=slurm_procid)
    if args.catalog_only:
        return

    # Extract the cutouts
    for sample in catalog_files:
        print("Processing file", sample)
        extract_cutouts(sample, args.data_dir, args.output_dir, 
                        num_processes=args.num_processes, proc_id=slurm_procid, healpix_idx=args.healpix_idx)

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Builds a catalog for the Legacy Survey images from DR10.')
    parser.add_argument('data_dir', type=str, help='Path to the local copy of the data')
    parser.add_argument('output_dir', type=str, help='Path to the output directory')
    parser.add_argument('--num_processes', type=int, default=20, help='Number of parallel processes to use')
    parser.add_argument('--catalog_only', action='store_true', help='Only compile the catalog, do not extract cutouts')
    parser.add_argument('--nsplits', type=int, default=10, help='Number of splits for the catalog')
    parser.add_argument('--healpix_idx', nargs="+", type=int, default=None, help='List of healpix indices to process')
    args = parser.parse_args()
    print(args.healpix_idx)
    main(args)
