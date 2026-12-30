import logging

import common

# The skript modifies text in the metadata of public datasets. It requires the parameters 'new_text' and 'old_text'


def replace_text_in_metadata(metadata, old_text: str, new_text: str):
    """
    Recursively iterates through the values in the metadata and replaces text
    """
    if not isinstance(metadata, dict):
        raise TypeError("metadata must be a dictionary!")  # Make sure metadata is a dict

    def recursive_replace(value):
        if isinstance(value, dict):  # If Dictionary, check all values
            return {key: recursive_replace(val) for key, val in value.items()}
        elif isinstance(value, list):  # If list, check all elements
            return [recursive_replace(item) for item in value]
        elif isinstance(value, str):  # If string, replace
            return value.replace(old_text, new_text)
        else:  # Leave all other types unchanged
            return value

    return recursive_replace(metadata)


def main():
    logging.info("get the IDs of the records")
    r = common.get_ods_export(
        "100057", "json", select="dataset_identifier", limit=-1, timezone="UTC", use_labels="false", epsg=4326
    )
    response_data = r.json()
    ids = [id["dataset_identifier"] for id in response_data]

    for id in ids:
        try:
            dataset_uid = common.get_ods_uid_by_id(id)
            metadata = common.get_ods_metadata(dataset_uid)
            if not metadata:
                logging.info(f"No metadata found for ID {id}")
                continue

            # Replace text
            new_text = "Open Data Basel-Stadt"
            old_text = "Fachstelle für OGD Basel-Stadt"
            updated_metadata = replace_text_in_metadata(metadata, old_text=old_text, new_text=new_text)

            # Update the dataset ( Update + Publish)
            common.set_ods_metadata(dataset_uid, updated_metadata)
            common.publish_ods_dataset(dataset_uid)
            logging.info(f"Successfully updated: {id}")
        except Exception as e:
            logging.info(f"Error in {id}: {str(e)}")


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    logging.info(f"Executing {__file__}...")
    main()
    logging.info("Job completed successfully!")
